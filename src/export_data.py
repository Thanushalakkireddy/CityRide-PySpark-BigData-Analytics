
from pathlib import Path

from pyspark.sql import SparkSession


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

CURATED_PATH = PROJECT_ROOT / "data" / "curated"
EXPORT_PATH = PROJECT_ROOT / "output" / "csv_exports"


# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("CityRide_CSV_Export")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# DATASETS TO EXPORT
# --------------------------------------------------

datasets = {
    # Aggregation outputs
    "hourly_demand": CURATED_PATH / "hourly_demand",
    "popular_routes": CURATED_PATH / "popular_routes",
    "zone_analysis": CURATED_PATH / "zone_analysis",
    "payment_analysis": CURATED_PATH / "payment_analysis",
    "borough_analysis": CURATED_PATH / "borough_analysis",

    # Spark SQL outputs
    "sql_overall_summary": CURATED_PATH / "sql_analysis" / "overall_summary",
    "sql_hourly_demand": CURATED_PATH / "sql_analysis" / "hourly_demand",
    "sql_top_routes": CURATED_PATH / "sql_analysis" / "top_routes",
    "sql_borough_revenue": CURATED_PATH / "sql_analysis" / "borough_revenue",
    "sql_payment_analysis": CURATED_PATH / "sql_analysis" / "payment_analysis",
    "sql_daily_analysis": CURATED_PATH / "sql_analysis" / "daily_analysis",
    "sql_top_pickup_zones": CURATED_PATH / "sql_analysis" / "top_pickup_zones",

    # Window function outputs
    "window_ranked_routes": CURATED_PATH / "window_analysis" / "row_number_routes",
    "window_ranked_zones": CURATED_PATH / "window_analysis" / "rank_pickup_zones",
    "window_revenue_routes": CURATED_PATH / "window_analysis" / "dense_rank_routes",
    "window_daily_comparison": CURATED_PATH / "window_analysis" / "lag_lead_daily_revenue",
    "window_cumulative_revenue": CURATED_PATH / "window_analysis" / "cumulative_daily_revenue",
}


# --------------------------------------------------
# EXPORT TO CSV
# --------------------------------------------------

EXPORT_PATH.mkdir(parents=True, exist_ok=True)

print("\n========== CITYRIDE CSV EXPORT ==========")

successful_exports = 0
failed_exports = []

for dataset_name, parquet_path in datasets.items():

    print(f"\nExporting: {dataset_name}")

    if not parquet_path.exists():
        print(f"SKIPPED: Source not found: {parquet_path}")
        failed_exports.append(dataset_name)
        continue

    try:
        df = spark.read.parquet(str(parquet_path))

        record_count = df.count()

        destination = EXPORT_PATH / dataset_name

        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .option("encoding", "UTF-8")
            .csv(str(destination))
        )

        print(f"Records: {record_count}")
        print(f"CSV folder: {destination}")

        successful_exports += 1

    except Exception as error:
        print(f"FAILED: {dataset_name}")
        print(str(error))
        failed_exports.append(dataset_name)


# --------------------------------------------------
# FINAL SUMMARY
# --------------------------------------------------

print("\n========== EXPORT SUMMARY ==========")
print("Successful exports:", successful_exports)
print("Failed or skipped exports:", len(failed_exports))

if failed_exports:
    print("Check these datasets:")
    for name in failed_exports:
        print("-", name)

print("\nExport location:", EXPORT_PATH)

if not failed_exports:
    print("\nSUCCESS: All curated datasets exported!")

spark.stop()
