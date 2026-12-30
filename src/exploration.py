
from pyspark.sql import functions as F
from spark_session import create_spark_session

# Initialize Spark
spark = create_spark_session()

# Load datasets
trips_df = spark.read.parquet(
    "data/raw/yellow_tripdata_2026-01.parquet"
)

zones_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/raw/taxi_zone_lookup.csv")
)

# =====================================
# 1. BASIC DATASET INFORMATION
# =====================================

print("\n========== BASIC INFORMATION ==========")

print("Total Taxi Records:", trips_df.count())
print("Total Taxi Columns:", len(trips_df.columns))

print("Total Zone Records:", zones_df.count())
print("Total Zone Columns:", len(zones_df.columns))


# =====================================
# 2. SCHEMA INSPECTION
# =====================================

print("\n========== TAXI DATA SCHEMA ==========")
trips_df.printSchema()

print("\n========== ZONE DATA SCHEMA ==========")
zones_df.printSchema()


# =====================================
# 3. NULL VALUE ANALYSIS
# =====================================

print("\n========== NULL VALUE ANALYSIS ==========")

null_counts = trips_df.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in trips_df.columns
])

null_counts.show(truncate=False)


# =====================================
# 4. DUPLICATE RECORD ANALYSIS
# =====================================

print("\n========== DUPLICATE ANALYSIS ==========")

total_records = trips_df.count()

distinct_records = trips_df.distinct().count()

duplicate_records = total_records - distinct_records

print("Total Records:", total_records)
print("Distinct Records:", distinct_records)
print("Duplicate Records:", duplicate_records)


# =====================================
# 5. NUMERIC DATA ANALYSIS
# =====================================

print("\n========== NUMERIC SUMMARY ==========")

trips_df.select(
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount"
).describe().show()


# =====================================
# 6. TIMESTAMP ANALYSIS
# =====================================

print("\n========== TIMESTAMP ANALYSIS ==========")

trips_df.select(
    F.min("tpep_pickup_datetime").alias("first_pickup"),
    F.max("tpep_pickup_datetime").alias("last_pickup"),
    F.min("tpep_dropoff_datetime").alias("first_dropoff"),
    F.max("tpep_dropoff_datetime").alias("last_dropoff")
).show(truncate=False)


# =====================================
# 7. INVALID DATA ANALYSIS
# =====================================

print("\n========== INVALID RECORD ANALYSIS ==========")

invalid_summary = trips_df.agg(
    F.count(
        F.when(F.col("passenger_count") <= 0, 1)
    ).alias("zero_or_negative_passengers"),

    F.count(
        F.when(F.col("trip_distance") <= 0, 1)
    ).alias("invalid_distance"),

    F.count(
        F.when(F.col("fare_amount") <= 0, 1)
    ).alias("zero_or_negative_fare"),

    F.count(
        F.when(
            F.col("tpep_dropoff_datetime")
            < F.col("tpep_pickup_datetime"), 1
        )
    ).alias("invalid_timestamps"),

    F.count(
        F.when(F.col("PULocationID").isNull(), 1)
    ).alias("missing_pickup_location"),

    F.count(
        F.when(F.col("DOLocationID").isNull(), 1)
    ).alias("missing_dropoff_location")
)

invalid_summary.show(truncate=False)


# =====================================
# 8. ZONE DATA QUALITY
# =====================================

print("\n========== ZONE DATA QUALITY ==========")

print(
    "Duplicate Location IDs:",
    zones_df.count() -
    zones_df.select("LocationID").distinct().count()
)

zones_df.select(
    F.count(
        F.when(F.col("LocationID").isNull(), 1)
    ).alias("missing_location_ids"),

    F.count(
        F.when(F.col("Borough").isNull(), 1)
    ).alias("missing_boroughs"),

    F.count(
        F.when(F.col("Zone").isNull(), 1)
    ).alias("missing_zones")
).show()


# =====================================
# 9. SAVE PROFILE REPORT
# =====================================

print("\n========== EXPLORATION COMPLETED ==========")

spark.stop()


