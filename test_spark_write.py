
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("CityRide_Parquet_Write_Test") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    # 2. Create sample data
    data = [
        (1, "Taxi", 150.50),
        (2, "Auto", 80.00),
        (3, "Bike", 45.00),
        (4, "Taxi", 200.00)
    ]

    columns = ["trip_id", "vehicle_type", "fare"]

    df = spark.createDataFrame(data, columns)

    # 3. Display sample data
    print("\n--- Sample Data ---")
    df.show()

    # 4. Write data in Parquet format
    output_path = "output/test_parquet"

    df.write \
        .mode("overwrite") \
        .parquet(output_path)

    print("\nSUCCESS: Parquet file written successfully!")

    # 5. Read the Parquet file
    print("\n--- Reading Parquet Data ---")

    parquet_df = spark.read.parquet(output_path)
    parquet_df.show()

    # 6. Verify row count
    count = parquet_df.count()

    print(f"Total Records: {count}")

    if count == 4:
        print("\nTEST PASSED: PySpark Parquet read/write is working!")
    else:
        print("\nTEST FAILED: Record count mismatch.")

except Exception as e:
    print("\nTEST FAILED!")
    print("Error:", str(e))
    raise

finally:
    spark.stop()
