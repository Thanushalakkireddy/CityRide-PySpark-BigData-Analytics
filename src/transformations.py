
from pathlib import Path
from pyspark.sql import functions as F
from spark_session import create_spark_session

spark = create_spark_session()

ROOT = Path(__file__).resolve().parent.parent

INPUT_PATH = str(ROOT / "data" / "processed" / "cleaned_trips")
OUTPUT_PATH = str(ROOT / "data" / "processed" / "transformed_trips")

df = spark.read.parquet(INPUT_PATH)

# Extract date and time features
transformed_df = (
    df
    .withColumn(
        "pickup_date",
        F.to_date("tpep_pickup_datetime")
    )
    .withColumn(
        "pickup_hour",
        F.hour("tpep_pickup_datetime")
    )
    .withColumn(
        "pickup_day",
        F.date_format("tpep_pickup_datetime", "EEEE")
    )
    .withColumn(
        "pickup_month",
        F.month("tpep_pickup_datetime")
    )
    .withColumn(
        "pickup_year",
        F.year("tpep_pickup_datetime")
    )
    .withColumn(
        "trip_duration_hours",
        F.round(F.col("trip_duration_minutes") / 60, 2)
    )
    .withColumn(
        "average_speed_mph",
        F.when(
            F.col("trip_duration_minutes") > 0,
            F.round(
                F.col("trip_distance") /
                (F.col("trip_duration_minutes") / 60),
                2
            )
        )
    )
    .withColumn(
        "tip_percentage",
        F.when(
            F.col("fare_amount") > 0,
            F.round(
                F.col("tip_amount") /
                F.col("fare_amount") * 100,
                2
            )
        )
    )
)

print("\n========== TRANSFORMED DATA ==========")

transformed_df.select(
    "pickup_date",
    "pickup_hour",
    "pickup_day",
    "pickup_month",
    "trip_distance",
    "trip_duration_minutes",
    "trip_duration_hours",
    "average_speed_mph",
    "fare_amount",
    "tip_percentage"
).show(10, truncate=False)

print("Transformed records:", transformed_df.count())

transformed_df.write.mode("overwrite").parquet(OUTPUT_PATH)

print("Transformed dataset saved:", OUTPUT_PATH)

spark.stop()
