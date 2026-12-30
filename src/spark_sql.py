
from pyspark.sql import SparkSession
from pathlib import Path

# --------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

INPUT_PATH = str(
    PROJECT_ROOT / "data" / "processed" / "enriched_trips"
)

OUTPUT_PATH = PROJECT_ROOT / "data" / "curated" / "sql_analysis"

spark = SparkSession.builder \
    .appName("CityRide_Spark_SQL_Analytics") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    # --------------------------------------------
    # 2. READ ENRICHED DATA
    # --------------------------------------------

    print("\nReading enriched taxi data...")

    df = spark.read.parquet(INPUT_PATH)

    print("Total records:", df.count())

    # Register temporary SQL view
    df.createOrReplaceTempView("taxi_trips")

    print("\nTemporary SQL view created: taxi_trips")

    # --------------------------------------------
    # 3. SQL QUERY 1: OVERALL BUSINESS SUMMARY
    # --------------------------------------------

    print("\n========== OVERALL BUSINESS SUMMARY ==========")

    overall_summary = spark.sql("""
        SELECT
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS average_fare,
            ROUND(AVG(trip_distance), 2) AS average_distance,
            ROUND(AVG(trip_duration_minutes), 2)
                AS average_duration_minutes
        FROM taxi_trips
    """)

    overall_summary.show(truncate=False)

    overall_summary.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "overall_summary")
    )

    # --------------------------------------------
    # 4. SQL QUERY 2: HOURLY DEMAND
    # --------------------------------------------

    print("\n========== HOURLY DEMAND ==========")

    hourly_demand = spark.sql("""
        SELECT
            pickup_hour,
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS revenue
        FROM taxi_trips
        GROUP BY pickup_hour
        ORDER BY total_trips DESC
    """)

    hourly_demand.show(24)

    hourly_demand.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "hourly_demand")
    )

    # --------------------------------------------
    # 5. SQL QUERY 3: TOP 10 POPULAR ROUTES
    # --------------------------------------------

    print("\n========== TOP 10 POPULAR ROUTES ==========")

    popular_routes = spark.sql("""
        SELECT
            pickup_zone,
            dropoff_zone,
            pickup_borough,
            dropoff_borough,
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS total_revenue
        FROM taxi_trips
        GROUP BY
            pickup_zone,
            dropoff_zone,
            pickup_borough,
            dropoff_borough
        ORDER BY total_trips DESC
        LIMIT 10
    """)

    popular_routes.show(truncate=False)

    popular_routes.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "top_routes")
    )

    # --------------------------------------------
    # 6. SQL QUERY 4: BOROUGH-WISE REVENUE
    # --------------------------------------------

    print("\n========== BOROUGH-WISE REVENUE ==========")

    borough_revenue = spark.sql("""
        SELECT
            pickup_borough,
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS average_fare
        FROM taxi_trips
        GROUP BY pickup_borough
        ORDER BY total_revenue DESC
    """)

    borough_revenue.show(truncate=False)

    borough_revenue.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "borough_revenue")
    )

    # --------------------------------------------
    # 7. SQL QUERY 5: PAYMENT ANALYSIS
    # --------------------------------------------

    print("\n========== PAYMENT METHOD ANALYSIS ==========")

    payment_analysis = spark.sql("""
        SELECT
            CASE
                WHEN payment_type = 0 THEN 'Unknown'
                WHEN payment_type = 1 THEN 'Credit Card'
                WHEN payment_type = 2 THEN 'Cash'
                WHEN payment_type = 3 THEN 'No Charge'
                WHEN payment_type = 4 THEN 'Dispute'
                WHEN payment_type = 5 THEN 'Unknown / Other'
                WHEN payment_type = 6 THEN 'Voided Trip'
                ELSE 'Unclassified'
            END AS payment_method,

            COUNT(*) AS total_trips,

            ROUND(SUM(total_amount), 2) AS total_revenue

        FROM taxi_trips

        GROUP BY payment_type

        ORDER BY total_trips DESC
    """)

    payment_analysis.show(truncate=False)

    payment_analysis.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "payment_analysis")
    )

    # --------------------------------------------
    # 8. SQL QUERY 6: DAILY TRIP ANALYSIS
    # --------------------------------------------

    print("\n========== DAILY TRIP ANALYSIS ==========")

    daily_analysis = spark.sql("""
        SELECT
            pickup_date,
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS daily_revenue,
            ROUND(AVG(fare_amount), 2) AS average_fare
        FROM taxi_trips
        GROUP BY pickup_date
        ORDER BY pickup_date
    """)

    daily_analysis.show(31)

    daily_analysis.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "daily_analysis")
    )

    # --------------------------------------------
    # 9. SQL QUERY 7: TOP PICKUP ZONES
    # --------------------------------------------

    print("\n========== TOP PICKUP ZONES ==========")

    top_zones = spark.sql("""
        SELECT
            pickup_zone,
            pickup_borough,
            COUNT(*) AS total_pickups,
            ROUND(SUM(total_amount), 2) AS total_revenue
        FROM taxi_trips
        GROUP BY pickup_zone, pickup_borough
        ORDER BY total_pickups DESC
        LIMIT 10
    """)

    top_zones.show(truncate=False)

    top_zones.write.mode("overwrite").parquet(
        str(OUTPUT_PATH / "top_pickup_zones")
    )

    # --------------------------------------------
    # 10. FINAL VALIDATION
    # --------------------------------------------

    print("\n========== SQL ANALYTICS SUMMARY ==========")

    print("Overall summary:", overall_summary.count())
    print("Hourly demand:", hourly_demand.count())
    print("Top routes:", popular_routes.count())
    print("Boroughs:", borough_revenue.count())
    print("Payment categories:", payment_analysis.count())
    print("Daily records:", daily_analysis.count())
    print("Top pickup zones:", top_zones.count())

    print("\nSUCCESS: All Spark SQL queries executed!")
    print("SQL outputs saved to:", OUTPUT_PATH)

except Exception as e:
    print("\nSPARK SQL EXECUTION FAILED!")
    print("Error:", str(e))
    raise

finally:
    spark.stop()
