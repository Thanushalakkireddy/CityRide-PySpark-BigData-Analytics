
from pathlib import Path
from spark_session import create_spark_session

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Dataset paths
PARQUET_PATH = (
    PROJECT_ROOT / "data" / "raw"
    / "yellow_tripdata_2026-01.parquet"
)

CSV_PATH = (
    PROJECT_ROOT / "data" / "raw"
    / "taxi_zone_lookup.csv"
)


def load_datasets():

    spark = create_spark_session()

    print("\nLoading Yellow Taxi Dataset...")

    trips_df = spark.read.parquet(str(PARQUET_PATH))

    print("\nLoading Taxi Zone Lookup...")

    zones_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(CSV_PATH))
    )

    print("\n========== TAXI DATA ==========")

    trips_df.printSchema()
    trips_df.show(5, truncate=False)

    print("\n========== ZONE DATA ==========")

    zones_df.printSchema()
    zones_df.show(5, truncate=False)

    print("\n========== DATASET COUNTS ==========")

    print("Taxi Records:", trips_df.count())
    print("Zone Records:", zones_df.count())

    return spark, trips_df, zones_df


if __name__ == "__main__":

    spark, trips_df, zones_df = load_datasets()

    spark.stop()
