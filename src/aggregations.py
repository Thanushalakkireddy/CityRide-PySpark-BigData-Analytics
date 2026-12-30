
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum, avg, round, desc, when
)
from pathlib import Path

# --------------------------------------------------
# 1. CREATE SPARK SESSION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

INPUT_PATH = str(
    PROJECT_ROOT / "data" / "processed" / "enriched_trips"
)

OUTPUT_ROOT = PROJECT_ROOT / "data" / "curated"

spark = SparkSession.builder \
    .appName("CityRide_Analytical_Aggregations") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    # --------------------------------------------------
    # 2. READ ENRICHED DATA
    # --------------------------------------------------

    print("\nReading enriched taxi data...")

    df = spark.read.parquet(INPUT_PATH)

    print("Total records:", df.count())

    print("\nAvailable columns:")
    df.printSchema()

    required_columns = [
        "pickup_date", "pickup_hour",
        "PULocationID", "DOLocationID",
        "pickup_zone", "dropoff_zone",
        "pickup_borough", "dropoff_borough",
        "payment_type", "fare_amount",
        "total_amount", "trip_distance",
        "tip_amount"
    ]

    missing = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Missing required columns: {missing}"
        )

    # --------------------------------------------------
    # 3. HOURLY DEMAND ANALYSIS
    # --------------------------------------------------

    print("\nCreating hourly demand analysis...")

    hourly_demand = df.groupBy(
        "pickup_date", "pickup_hour"
    ).agg(
        count("*").alias("total_trips"),
        round(avg("fare_amount"), 2).alias("average_fare"),
        round(sum("total_amount"), 2).alias("total_revenue")
    ).orderBy(
        "pickup_date", "pickup_hour"
    )

    hourly_demand.write.mode("overwrite").parquet(
        str(OUTPUT_ROOT / "hourly_demand")
    )

    print("Hourly demand analysis saved.")

    # --------------------------------------------------
    # 4. POPULAR ROUTES ANALYSIS
    # --------------------------------------------------

    print("\nCreating popular routes analysis...")

    popular_routes = df.groupBy(
        "PULocationID",
        "pickup_zone",
        "pickup_borough",
        "DOLocationID",
        "dropoff_zone",
        "dropoff_borough"
    ).agg(
        count("*").alias("total_trips"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("fare_amount"), 2).alias("average_fare"),
        round(avg("trip_distance"), 2).alias("average_distance")
    ).orderBy(
        desc("total_trips")
    )

    popular_routes.write.mode("overwrite").parquet(
        str(OUTPUT_ROOT / "popular_routes")
    )

    print("Popular routes analysis saved.")

    # --------------------------------------------------
    # 5. PICKUP ZONE ANALYSIS
    # --------------------------------------------------

    print("\nCreating zone analysis...")

    zone_analysis = df.groupBy(
        "PULocationID",
        "pickup_zone",
        "pickup_borough"
    ).agg(
        count("*").alias("total_pickups"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("fare_amount"), 2).alias("average_fare"),
        round(avg("trip_distance"), 2).alias("average_distance")
    ).orderBy(
        desc("total_pickups")
    )

    zone_analysis.write.mode("overwrite").parquet(
        str(OUTPUT_ROOT / "zone_analysis")
    )

    print("Zone analysis saved.")

    # --------------------------------------------------
    # 6. PAYMENT METHOD ANALYSIS
    # --------------------------------------------------

    print("\nCreating payment analysis...")

    payment_analysis = df.withColumn(
        "payment_method",
        when(col("payment_type") == 0, "Unknown")
        .when(col("payment_type") == 1, "Credit Card")
        .when(col("payment_type") == 2, "Cash")
        .when(col("payment_type") == 3, "No Charge")
        .when(col("payment_type") == 4, "Dispute")
        .when(col("payment_type") == 5, "Unknown / Other")
        .when(col("payment_type") == 6, "Voided Trip")
        .otherwise("Unclassified")
    ).groupBy(
        "payment_method"
    ).agg(
        count("*").alias("total_trips"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("total_amount"), 2).alias("average_payment"),
        round(avg("tip_amount"), 2).alias("average_tip")
    ).orderBy(
        desc("total_trips")
    )

    payment_analysis.write.mode("overwrite").parquet(
        str(OUTPUT_ROOT / "payment_analysis")
    )

    print("Payment analysis saved.")

    # --------------------------------------------------
    # 7. BOROUGH ANALYSIS
    # --------------------------------------------------

    print("\nCreating borough analysis...")

    borough_analysis = df.groupBy(
        "pickup_borough"
    ).agg(
        count("*").alias("total_trips"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("fare_amount"), 2).alias("average_fare"),
        round(avg("trip_distance"), 2).alias("average_distance"),
        round(avg("tip_amount"), 2).alias("average_tip")
    ).orderBy(
        desc("total_trips")
    )

    borough_analysis.write.mode("overwrite").parquet(
        str(OUTPUT_ROOT / "borough_analysis")
    )

    print("Borough analysis saved.")

    # --------------------------------------------------
    # 8. DISPLAY TOP RESULTS
    # --------------------------------------------------

    print("\n========== TOP 10 POPULAR ROUTES ==========")
    popular_routes.show(10, truncate=False)

    print("\n========== TOP 10 PICKUP ZONES ==========")
    zone_analysis.show(10, truncate=False)

    print("\n========== PAYMENT ANALYSIS ==========")
    payment_analysis.show(truncate=False)

    print("\n========== BOROUGH ANALYSIS ==========")
    borough_analysis.show(truncate=False)

    print("\n========== AGGREGATION SUMMARY ==========")
    print("Hourly demand records:", hourly_demand.count())
    print("Popular routes:", popular_routes.count())
    print("Pickup zones:", zone_analysis.count())
    print("Payment methods:", payment_analysis.count())
    print("Boroughs:", borough_analysis.count())

    print("\nSUCCESS: All analytical aggregations completed!")

except Exception as e:
    print("\nAGGREGATION FAILED!")
    print("Error:", str(e))
    raise

finally:
    spark.stop()
