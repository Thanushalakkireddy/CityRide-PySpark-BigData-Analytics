
from pathlib import Path
from pyspark.sql import SparkSession

# Project directories
PROJECT_ROOT = Path(__file__).resolve().parent.parent

ENRICHED_PATH = PROJECT_ROOT / "data" / "processed" / "enriched_trips"
HOURLY_PATH = PROJECT_ROOT / "data" / "curated" / "hourly_demand"

OUTPUT_PATH = PROJECT_ROOT / "output" / "file_format_demo"

CSV_PATH = OUTPUT_PATH / "cleaned_sample_csv"
JSON_PATH = OUTPUT_PATH / "cleaned_sample_json"
PARQUET_PATH = OUTPUT_PATH / "cleaned_sample_parquet"
AGGREGATE_PARQUET_PATH = OUTPUT_PATH / "hourly_demand_parquet"

spark = (
    SparkSession.builder
    .appName("CityRide_File_Format_Demo")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("\n========== CITYRIDE FILE FORMAT DEMO ==========\n")

    # 1. Read cleaned and enriched data
    print("Reading enriched taxi records...")

    trips = spark.read.parquet(str(ENRICHED_PATH))

    # Create a manageable sample of 10,000 records
    sample = trips.limit(10000)

    sample_count = sample.count()
    print("Sample records:", sample_count)

    # 2. Write sample to CSV
    print("\nWriting CSV sample...")

    (
        sample.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .option("encoding", "UTF-8")
        .csv(str(CSV_PATH))
    )

    print("CSV saved:", CSV_PATH)

    # 3. Write sample to JSON
    print("\nWriting JSON sample...")

    (
        sample.coalesce(1)
        .write.mode("overwrite")
        .json(str(JSON_PATH))
    )

    print("JSON saved:", JSON_PATH)

    # 4. Write sample to Parquet
    print("\nWriting Parquet sample...")

    (
        sample.coalesce(1)
        .write.mode("overwrite")
        .parquet(str(PARQUET_PATH))
    )

    print("Parquet saved:", PARQUET_PATH)

    # 5. Write an aggregate result to Parquet
    print("\nWriting hourly demand aggregate to Parquet...")

    hourly = spark.read.parquet(str(HOURLY_PATH))

    (
        hourly.write.mode("overwrite")
        .parquet(str(AGGREGATE_PARQUET_PATH))
    )

    print("Aggregate Parquet saved:", AGGREGATE_PARQUET_PATH)

    # 6. Read Parquet back and verify
    print("\nReading Parquet sample back into Spark...")

    parquet_df = spark.read.parquet(str(PARQUET_PATH))

    print("Parquet row count:", parquet_df.count())
    print("Parquet schema:")
    parquet_df.printSchema()

    print("Sample records:")
    parquet_df.show(5, truncate=False)

    # 7. Read JSON back and inspect
    print("\nReading JSON sample back into Spark...")

    json_df = spark.read.json(str(JSON_PATH))

    print("JSON row count:", json_df.count())
    json_df.show(5, truncate=False)

    # 8. Compare CSV and Parquet file sizes
    def folder_size(folder):
        total = 0
        for file in Path(folder).rglob("*"):
            if file.is_file():
                total += file.stat().st_size
        return total

    csv_size = folder_size(CSV_PATH)
    parquet_size = folder_size(PARQUET_PATH)

    print("\n========== FILE SIZE COMPARISON ==========")
    print(f"CSV size:     {csv_size / (1024 * 1024):.2f} MB")
    print(f"Parquet size: {parquet_size / (1024 * 1024):.2f} MB")

    if csv_size > 0:
        reduction = (1 - parquet_size / csv_size) * 100
        print(f"Parquet size reduction compared with CSV: {reduction:.2f}%")

    print("\nSUCCESS: CSV, JSON and Parquet demonstration completed!")

finally:
    spark.stop()
