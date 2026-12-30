
from pathlib import Path
from pyspark.sql import functions as F
from spark_session import create_spark_session

spark = create_spark_session()

ROOT = Path(__file__).resolve().parent.parent

TRIPS_PATH = str(ROOT / "data" / "processed" / "transformed_trips")
ZONES_PATH = str(ROOT / "data" / "raw" / "taxi_zone_lookup.csv")
OUTPUT_PATH = str(ROOT / "data" / "processed" / "enriched_trips")

trips_df = spark.read.parquet(TRIPS_PATH)

zones_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(ZONES_PATH)
)

# Create separate pickup and dropoff zone references
pickup_zones = zones_df.select(
    F.col("LocationID").alias("PULocationID"),
    F.col("Borough").alias("pickup_borough"),
    F.col("Zone").alias("pickup_zone")
)

dropoff_zones = zones_df.select(
    F.col("LocationID").alias("DOLocationID"),
    F.col("Borough").alias("dropoff_borough"),
    F.col("Zone").alias("dropoff_zone")
)

# Join pickup information
enriched_df = trips_df.join(
    pickup_zones,
    on="PULocationID",
    how="left"
)

# Join dropoff information
enriched_df = enriched_df.join(
    dropoff_zones,
    on="DOLocationID",
    how="left"
)

print("\n========== ENRICHED DATA ==========")

enriched_df.select(
    "PULocationID",
    "pickup_borough",
    "pickup_zone",
    "DOLocationID",
    "dropoff_borough",
    "dropoff_zone",
    "trip_distance",
    "fare_amount"
).show(10, truncate=False)

print("Enriched records:", enriched_df.count())

print("\n========== UNMATCHED ZONES ==========")

enriched_df.select(
    F.count(
        F.when(F.col("pickup_zone").isNull(), 1)
    ).alias("unmatched_pickup"),
    F.count(
        F.when(F.col("dropoff_zone").isNull(), 1)
    ).alias("unmatched_dropoff")
).show()

enriched_df.write.mode("overwrite").parquet(OUTPUT_PATH)

print("Enriched data saved:", OUTPUT_PATH)

spark.stop()
