
from pyspark.sql import functions as F
from spark_session import create_spark_session

spark = create_spark_session()

df = spark.read.parquet(
    "data/raw/yellow_tripdata_2026-01.parquet"
)

print("\n========== 1. MISSING VALUE PATTERN ==========")

missing_columns = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

df.groupBy(
    *[
        F.col(c).isNull().alias(f"{c}_missing")
        for c in missing_columns
    ]
).count().orderBy(F.desc("count")).show(
    20, truncate=False
)

print("\n========== 2. PASSENGER COUNT DISTRIBUTION ==========")

df.groupBy("passenger_count").count().orderBy(
    "passenger_count"
).show(20, truncate=False)

print("\n========== 3. TRIP DISTANCE PERCENTILES ==========")

df.select(
    F.expr(
        "percentile_approx(trip_distance, "
        "array(0.25, 0.50, 0.75, 0.90, 0.95, 0.99))"
    ).alias("distance_percentiles")
).show(truncate=False)

print("\n========== 4. FARE AMOUNT PERCENTILES ==========")

df.select(
    F.expr(
        "percentile_approx(fare_amount, "
        "array(0.25, 0.50, 0.75, 0.90, 0.95, 0.99))"
    ).alias("fare_percentiles")
).show(truncate=False)

print("\n========== 5. PAYMENT TYPE DISTRIBUTION ==========")

df.groupBy("payment_type").count().orderBy(
    "payment_type"
).show(truncate=False)


print("\n========== 6. TRIP DURATION ANALYSIS ==========")

duration_df = df.withColumn(
    "trip_duration_minutes",
    F.expr(
        "timestampdiff(SECOND, "
        "tpep_pickup_datetime, "
        "tpep_dropoff_datetime)"
    ) / 60
)

duration_df.select(
    F.min("trip_duration_minutes").alias("minimum_minutes"),
    F.max("trip_duration_minutes").alias("maximum_minutes"),
    F.avg("trip_duration_minutes").alias("average_minutes")
).show(truncate=False)


print("\n========== 7. EXTREME TRIP DISTANCES ==========")

df.orderBy(
    F.desc("trip_distance")
).select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "total_amount"
).show(10, truncate=False)

print("\n========== 8. NEGATIVE FARE EXAMPLES ==========")

df.filter(
    F.col("fare_amount") < 0
).select(
    "VendorID",
    "tpep_pickup_datetime",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "payment_type"
).show(10, truncate=False)

print("\n========== 9. FEBRUARY RECORDS ==========")

df.filter(
    F.col("tpep_pickup_datetime") >= F.to_timestamp(
        F.lit("2026-02-01 00:00:00")
    )
).select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount"
).show(10, truncate=False)

print("\n========== INVESTIGATION COMPLETED ==========")

spark.stop()


