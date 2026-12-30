
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

INPUT_PATH = str(
    PROJECT_ROOT / "data" / "processed" / "enriched_trips"
)

OUTPUT_PATH = PROJECT_ROOT / "data" / "curated" / "window_analysis"


# --------------------------------------------------
# CREATE SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("CityRide_Window_Functions")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# READ ENRICHED DATA
# --------------------------------------------------

print("\nReading enriched taxi data...")

df = spark.read.parquet(INPUT_PATH)

print("Total records:", df.count())
df.createOrReplaceTempView("taxi_trips")


# --------------------------------------------------
# 1. ROW_NUMBER: RANK ROUTES WITHIN EACH BOROUGH
# --------------------------------------------------

print("\n1. ROW_NUMBER - Route ranking within borough")

route_counts = (
    df.groupBy(
        "pickup_borough",
        "pickup_zone",
        "dropoff_zone"
    )
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue")
    )
)

borough_window = (
    Window
    .partitionBy("pickup_borough")
    .orderBy(
        F.desc("total_trips"),
        F.asc("pickup_zone"),
        F.asc("dropoff_zone")
    )
)

ranked_routes = route_counts.withColumn(
    "route_row_number",
    F.row_number().over(borough_window)
)

ranked_routes.show(10, truncate=False)

ranked_routes.write.mode("overwrite").parquet(
    str(OUTPUT_PATH / "row_number_routes")
)


# --------------------------------------------------
# 2. RANK: RANK PICKUP ZONES BY TRIP DEMAND
# --------------------------------------------------

print("\n2. RANK - Pickup zones by trip demand")

zone_counts = (
    df.groupBy("pickup_zone", "pickup_borough")
    .agg(
        F.count("*").alias("total_pickups"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue")
    )
)

zone_window = Window.orderBy(F.desc("total_pickups"))

ranked_zones = zone_counts.withColumn(
    "demand_rank",
    F.rank().over(zone_window)
)

ranked_zones.orderBy("demand_rank").show(10, truncate=False)

ranked_zones.write.mode("overwrite").parquet(
    str(OUTPUT_PATH / "rank_pickup_zones")
)


# --------------------------------------------------
# 3. DENSE_RANK: ROUTES BY REVENUE
# --------------------------------------------------

print("\n3. DENSE_RANK - Routes by revenue")

route_revenue = (
    df.groupBy("pickup_zone", "dropoff_zone")
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue")
    )
)

revenue_window = Window.orderBy(F.desc("total_revenue"))

ranked_revenue = route_revenue.withColumn(
    "revenue_dense_rank",
    F.dense_rank().over(revenue_window)
)

ranked_revenue.orderBy("revenue_dense_rank").show(10, truncate=False)

ranked_revenue.write.mode("overwrite").parquet(
    str(OUTPUT_PATH / "dense_rank_routes")
)


# --------------------------------------------------
# 4. LAG AND LEAD: DAILY REVENUE COMPARISON
# --------------------------------------------------

print("\n4. LAG and LEAD - Daily revenue comparison")

daily_revenue = (
    df.groupBy("pickup_date")
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("daily_revenue")
    )
)

daily_window = Window.orderBy("pickup_date")

daily_comparison = (
    daily_revenue
    .withColumn(
        "previous_day_revenue",
        F.lag("daily_revenue", 1).over(daily_window)
    )
    .withColumn(
        "next_day_revenue",
        F.lead("daily_revenue", 1).over(daily_window)
    )
    .withColumn(
        "revenue_change_from_previous_day",
        F.round(
            F.col("daily_revenue") - F.col("previous_day_revenue"),
            2
        )
    )
)

daily_comparison.orderBy("pickup_date").show(40, truncate=False)

daily_comparison.write.mode("overwrite").parquet(
    str(OUTPUT_PATH / "lag_lead_daily_revenue")
)


# --------------------------------------------------
# 5. RUNNING TOTAL: CUMULATIVE DAILY REVENUE
# --------------------------------------------------

print("\n5. RUNNING TOTAL - Cumulative revenue")

running_window = (
    Window
    .orderBy("pickup_date")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

cumulative_revenue = daily_revenue.withColumn(
    "cumulative_revenue",
    F.round(
        F.sum("daily_revenue").over(running_window),
        2
    )
)

cumulative_revenue.orderBy("pickup_date").show(40, truncate=False)

cumulative_revenue.write.mode("overwrite").parquet(
    str(OUTPUT_PATH / "cumulative_daily_revenue")
)


# --------------------------------------------------
# 6. SUMMARY AND VALIDATION
# --------------------------------------------------

print("\n========== WINDOW FUNCTIONS SUMMARY ==========")

outputs = [
    ("ROW_NUMBER routes", ranked_routes, "row_number_routes"),
    ("RANK pickup zones", ranked_zones, "rank_pickup_zones"),
    ("DENSE_RANK routes", ranked_revenue, "dense_rank_routes"),
    ("LAG and LEAD daily revenue", daily_comparison, "lag_lead_daily_revenue"),
    ("Cumulative daily revenue", cumulative_revenue, "cumulative_daily_revenue")
]

for name, result_df, folder in outputs:
    print(f"{name}: {result_df.count()} records")
    print(f"Saved: {OUTPUT_PATH / folder}")

print("\nSUCCESS: All window function analyses completed!")
print("Output directory:", OUTPUT_PATH)

spark.stop()
