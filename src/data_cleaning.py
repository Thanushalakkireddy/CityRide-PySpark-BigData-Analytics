
from pathlib import Path
from pyspark.sql import functions as F
from spark_session import create_spark_session

spark = create_spark_session()

ROOT = Path(__file__).resolve().parent.parent

INPUT_PATH = str(ROOT / "data" / "raw" / "yellow_tripdata_2026-01.parquet")
CLEAN_PATH = str(ROOT / "data" / "processed" / "cleaned_trips")
REJECT_PATH = str(ROOT / "data" / "processed" / "rejected_trips")

print("Reading raw taxi data...")
raw_df = spark.read.parquet(INPUT_PATH)

raw_count = raw_df.count()
print("Original records:", raw_count)

# Step 1: Remove exact duplicate rows
df = raw_df.dropDuplicates()
deduplicated_count = df.count()

duplicates_removed = raw_count - deduplicated_count

print("Records after duplicate removal:", deduplicated_count)
print("Duplicates removed:", duplicates_removed)

# Step 2: Calculate trip duration
df = df.withColumn(
    "trip_duration_minutes",
    F.expr(
        "timestampdiff(SECOND, "
        "tpep_pickup_datetime, "
        "tpep_dropoff_datetime)"
    ) / 60
)

# Step 3: Create rejection reasons
rejection_conditions = [
    F.when(
        F.col("tpep_pickup_datetime").isNull(),
        F.lit("Missing pickup timestamp")
    ),
    F.when(
        F.col("tpep_dropoff_datetime").isNull(),
        F.lit("Missing dropoff timestamp")
    ),
    F.when(
        F.col("tpep_dropoff_datetime") <
        F.col("tpep_pickup_datetime"),
        F.lit("Dropoff before pickup")
    ),
    F.when(
        F.col("PULocationID").isNull(),
        F.lit("Missing pickup location")
    ),
    F.when(
        F.col("DOLocationID").isNull(),
        F.lit("Missing dropoff location")
    ),
    F.when(
        F.col("trip_distance").isNull() |
        (F.col("trip_distance") <= 0),
        F.lit("Invalid trip distance")
    ),
    F.when(
        F.col("fare_amount").isNull() |
        (F.col("fare_amount") < 0),
        F.lit("Invalid fare amount")
    )
]

df = df.withColumn(
    "rejection_reason",
    F.concat_ws(" | ", *rejection_conditions)
)

# Step 4: Add data-quality flags
df = (
    df
    .withColumn(
        "passenger_count_missing",
        F.col("passenger_count").isNull()
    )
    .withColumn(
        "passenger_count_invalid",
        F.col("passenger_count").isNotNull() &
        (F.col("passenger_count") <= 0)
    )
    .withColumn(
        "extreme_trip_duration",
        F.col("trip_duration_minutes") > 1440
    )
    .withColumn(
        "extreme_trip_distance",
        F.col("trip_distance") > 100
    )
)

# Step 5: Separate accepted and rejected records
cleaned_df = df.filter(
    F.col("rejection_reason") == ""
)

rejected_df = df.filter(
    F.col("rejection_reason") != ""
)

cleaned_count = cleaned_df.count()
rejected_count = rejected_df.count()

print("\n========== CLEANING SUMMARY ==========")
print("Original records:", raw_count)
print("Duplicates removed:", duplicates_removed)
print("Cleaned records:", cleaned_count)
print("Rejected records:", rejected_count)

# Step 6: Verify record reconciliation
accounted_records = (
    duplicates_removed + cleaned_count + rejected_count
)

print("\n========== RECONCILIATION ==========")
print("Original records:", raw_count)
print("Accounted records:", accounted_records)
print("Difference:", raw_count - accounted_records)

if raw_count != accounted_records:
    raise ValueError("Record reconciliation failed!")

print("RECORD RECONCILIATION SUCCESSFUL")

# Step 7: Display rejection reasons
print("\n========== REJECTION REASONS ==========")

rejected_df.groupBy(
    "rejection_reason"
).count().orderBy(
    F.desc("count")
).show(20, truncate=False)

# Step 8: Save Parquet datasets
cleaned_df.write.mode("overwrite").parquet(CLEAN_PATH)
rejected_df.write.mode("overwrite").parquet(REJECT_PATH)

print("\n========== OUTPUT SAVED ==========")
print("Cleaned data:", CLEAN_PATH)
print("Rejected data:", REJECT_PATH)

spark.stop()
