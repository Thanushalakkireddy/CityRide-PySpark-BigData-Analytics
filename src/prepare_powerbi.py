
from pathlib import Path
import shutil

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXPORT_ROOT = PROJECT_ROOT / "output" / "csv_exports"
POWERBI_ROOT = PROJECT_ROOT / "output" / "powerbi"

datasets = {
    "01_overall_summary": "sql_overall_summary",
    "02_hourly_demand": "sql_hourly_demand",
    "03_borough_revenue": "sql_borough_revenue",
    "04_top_routes": "sql_top_routes",
    "05_payment_analysis": "sql_payment_analysis",
    "06_top_pickup_zones": "sql_top_pickup_zones",
}

POWERBI_ROOT.mkdir(parents=True, exist_ok=True)

print("\n========== PREPARING POWER BI FILES ==========\n")

for output_name, source_folder in datasets.items():
    source_path = EXPORT_ROOT / source_folder
    csv_files = list(source_path.glob("part-*.csv"))

    if not csv_files:
        print(f"SKIPPED: {source_folder} - CSV file not found")
        continue

    destination = POWERBI_ROOT / f"{output_name}.csv"
    shutil.copyfile(csv_files[0], destination)

    print(f"SUCCESS: {destination.name}")

print("\nPower BI files location:")
print(POWERBI_ROOT)
print("\nPreparation completed!")
