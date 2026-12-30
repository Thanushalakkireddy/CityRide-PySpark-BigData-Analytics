
from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA = PROJECT_ROOT / "data"
PROCESSED = DATA / "processed"
CURATED = DATA / "curated"

spark = (
    SparkSession.builder
    .appName("CityRide_Final_Validation")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "=" * 60)
print("       CITYRIDE PROJECT - FINAL VALIDATION")
print("=" * 60)

def read_count(path):
    if not path.exists():
        print(f"NOT FOUND: {path}")
        return None
    return spark.read.parquet(str(path)).count()

# 1. Record count validation
print("\n1. RECORD COUNT VALIDATION")

raw_count = read_count(DATA / "raw" / "yellow_tripdata_2026-01.parquet")
clean_count = read_count(PROCESSED / "cleaned_trips")
rejected_count = read_count(PROCESSED / "rejected_trips")
transformed_count = read_count(PROCESSED / "transformed_trips")
enriched_count = read_count(PROCESSED / "enriched_trips")

print("Raw records:", raw_count)
print("Cleaned records:", clean_count)
print("Rejected records:", rejected_count)
print("Transformed records:", transformed_count)
print("Enriched records:", enriched_count)

if raw_count is not None and clean_count is not None and rejected_count is not None:
    reconciliation = clean_count + rejected_count
    print("Reconciliation:", reconciliation)
    print("Record reconciliation:", "PASS" if raw_count == reconciliation else "FAIL")

if clean_count is not None and transformed_count is not None:
    print("Transformation count:", "PASS" if clean_count == transformed_count else "FAIL")

if transformed_count is not None and enriched_count is not None:
    print("Enrichment count:", "PASS" if transformed_count == enriched_count else "FAIL")

# 2. Zone enrichment validation
print("\n2. ZONE ENRICHMENT VALIDATION")

enriched_path = PROCESSED / "enriched_trips"

if enriched_path.exists():
    df = spark.read.parquet(str(enriched_path))
    columns = df.columns

    for column in ["pickup_zone", "dropoff_zone"]:
        if column in columns:
            null_count = df.filter(df[column].isNull()).count()
            print(f"{column} null records:", null_count)
            print(f"{column} validation:", "PASS" if null_count == 0 else "CHECK")
        else:
            print(f"{column}: Column not found - CHECK schema")

# 3. Curated output validation
print("\n3. ANALYTICAL OUTPUT VALIDATION")

expected_outputs = [
    "hourly_demand",
    "popular_routes",
    "zone_analysis",
    "payment_analysis",
    "borough_analysis",
    "sql_analysis",
    "window_analysis"
]

for folder in expected_outputs:
    path = CURATED / folder
    print(folder, ":", "PASS" if path.exists() else "MISSING")

# 4. Power BI export validation
print("\n4. POWER BI EXPORT VALIDATION")

export_candidates = [
    PROJECT_ROOT / "output" / "powerbi",
    PROJECT_ROOT / "output" / "csv_exports"
]

export_path = next((p for p in export_candidates if p.exists()), None)

if export_path:
    csv_files = list(export_path.rglob("*.csv"))
    print("Export folder:", export_path)
    print("CSV files found:", len(csv_files))
    print("CSV export validation:", "PASS" if csv_files else "CHECK")
else:
    print("Power BI export folder not found - CHECK")

# 5. Dashboard validation
print("\n5. POWER BI DASHBOARD VALIDATION")

dashboard = PROJECT_ROOT / "CityRide_Dashboard.pbix"

if dashboard.exists():
    print("Dashboard:", dashboard.name)
    print("Dashboard size:", round(dashboard.stat().st_size / (1024 * 1024), 2), "MB")
    print("Dashboard validation:", "PASS" if dashboard.stat().st_size > 0 else "FAIL")
else:
    print("CityRide_Dashboard.pbix not found in project root")

print("\n" + "=" * 60)
print("          FINAL VALIDATION COMPLETED")
print("=" * 60)

spark.stop()
