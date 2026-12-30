# CITYRIDE – URBAN TAXI TRIP ANALYTICS USING PYSPARK

## 1. Project Overview

CityRide is an end-to-end Big Data Analytics project developed using Apache Spark and PySpark. The project analyses NYC Yellow Taxi trip records to identify travel patterns, passenger demand, popular taxi routes, borough-wise revenue and payment trends.

The main objective is to process millions of taxi records efficiently using distributed data processing concepts and convert raw data into meaningful business insights through analytical processing and Power BI visualizations.

## 2. Problem Statement

Urban transportation generates large volumes of data every day. Analysing this data manually is difficult and time-consuming.

This project uses PySpark to process large taxi datasets, clean inaccurate records, enrich trips with geographical information and perform advanced analytics to help understand urban transportation patterns.

## 3. Project Objectives

- Process millions of taxi trip records using Apache Spark.
- Understand RDD transformations and actions.
- Perform data cleaning and data quality validation.
- Apply DataFrame transformations.
- Enrich trip data using taxi zone lookup information.
- Perform analytical aggregations using PySpark.
- Execute business queries using Spark SQL.
- Apply Spark Window Functions.
- Export analytical results in different data formats.
- Build an interactive dashboard using Power BI.

## 4. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Programming language |
| PySpark | Distributed data processing |
| Apache Spark | Big Data processing engine |
| RDD | Low-level distributed data processing |
| Spark DataFrames | Structured data processing |
| Spark SQL | SQL-based analytics |
| Window Functions | Ranking and analytical calculations |
| Parquet | Columnar data storage |
| CSV / JSON | Data exchange and export |
| Power BI | Data visualization |
| VS Code | Development environment |

## 5. Dataset Description

The project uses two datasets:

1. NYC Yellow Taxi Trip Records – January 2026.
2. Taxi Zone Lookup Dataset.

The taxi dataset contains trip information such as pickup and drop-off timestamps, passenger count, trip distance, fare amount, tip amount, payment type and location IDs.

The taxi zone lookup dataset provides zone names and borough information for geographical enrichment.

## 6. Project Architecture

```text
NYC Taxi Trip Dataset (Parquet)
              |
              v
Taxi Zone Lookup Dataset (CSV)
              |
              v
       Data Ingestion
              |
              v
       Data Exploration
              |
              v
        RDD Processing
              |
              v
        Data Cleaning
              |
              v
       Data Transformation
              |
              v
        Zone Enrichment
              |
              v
      PySpark Aggregations
              |
              v
          Spark SQL
              |
              v
       Window Functions
              |
              v
      Curated Analytical Data
              |
              v
       CSV / JSON / Parquet
              |
              v
       Power BI Dashboard
```

## 7. Implementation Modules

### 7.1 Data Ingestion
Loaded the NYC taxi trip Parquet dataset and taxi zone lookup CSV dataset into Spark.

### 7.2 Data Exploration
Examined dataset schemas, record counts, column information and basic statistics.

### 7.3 RDD Processing
Applied fundamental RDD operations, transformations and actions to understand distributed data processing.

### 7.4 Data Cleaning
Identified and handled invalid trip records, missing values, invalid distances, invalid fare amounts and incorrect trip timestamps.

### 7.5 Data Transformation
Created additional analytical columns, including:
- Pickup date
- Pickup hour
- Pickup day
- Pickup month
- Pickup year
- Trip duration in hours
- Average speed
- Tip percentage

### 7.6 Zone Enrichment
Joined taxi trip records with the taxi zone lookup dataset to obtain pickup and drop-off zone names and boroughs.

### 7.7 PySpark Aggregations
Performed analytical operations to identify:
- Hourly taxi demand
- Popular routes
- Pickup zone statistics
- Payment method analysis
- Borough-wise revenue

### 7.8 Spark SQL
Executed SQL queries to analyse overall trip statistics, hourly demand, popular routes, borough revenue, payment categories, daily activity and top pickup zones.

### 7.9 Window Functions
Implemented:
- ROW_NUMBER()
- RANK()
- DENSE_RANK()
- LAG()
- LEAD()
- Cumulative SUM()

These functions were used for route ranking, pickup zone ranking and daily revenue comparisons.

### 7.10 Data Export
Saved curated analytical results in structured output folders and exported CSV datasets for visualization.

### 7.11 Power BI Dashboard
Developed a dashboard containing:
- Total trips
- Total revenue
- Average fare
- Average trip duration
- Hourly taxi demand
- Borough-wise revenue
- Popular taxi routes
- Payment method distribution

## 8. Data Quality Results

| Metric | Records |
|---|---:|
| Original records | 3,724,889 |
| Cleaned records | 3,562,442 |
| Rejected records | 162,447 |
| Reconciliation difference | 0 |

The record reconciliation confirms that all original records are accounted for between the cleaned and rejected datasets.

## 9. Key Analytical Results

| Metric | Result |
|---|---:|
| Total valid trips | 3,562,442 |
| Total revenue | $105.51 million |
| Average fare | $21.02 |
| Average trip distance | 6.7 miles |
| Average trip duration | 17.26 minutes |
| Peak demand hour | 6 PM |
| Trips during peak hour | 232,896 |
| Highest-revenue borough | Manhattan |

## 10. Business Insights

1. Manhattan contributes the highest share of taxi revenue among the analysed boroughs.
2. Evening hours show strong taxi demand, with 6 PM recording the highest number of trips.
3. Airport routes contribute significant revenue and are important for transportation planning.

## 11. Business Recommendations

1. Taxi operators can allocate additional vehicles during evening peak-demand periods.
2. Transportation companies can improve vehicle availability around high-demand pickup zones and airports.
3. Route and borough analytics can support better operational planning.

## 12. Project Folder Structure

```text
cityride_pyspark/
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── curated/
│
├── src/
│   ├── spark_session.py
│   ├── ingestion.py
│   ├── exploration.py
│   ├── data_cleaning.py
│   ├── transformations.py
│   ├── zone_enrichment.py
│   ├── aggregations.py
│   ├── spark_sql.py
│   ├── window_functions.py
│   └── export_data.py
│
├── notebooks/
├── output/
├── screenshots/
├── README.md
├── requirements.txt
└── CityRide_Dashboard.pbix
```

## 13. How to Run the Project

Activate the virtual environment:

```powershell
.\venv\Scripts\Activate.ps1
```

Run the project modules in the following order:

```powershell
python .\src\spark_session.py
python .\src\ingestion.py
python .\src\exploration.py
python .\src\data_cleaning.py
python .\src\transformations.py
python .\src\zone_enrichment.py
python .\src\aggregations.py
python .\src\spark_sql.py
python .\src\window_functions.py
python .\src\export_data.py
```

Note: Execute only the scripts that are designed to be run independently. Check the script contents before running spark_session.py if it is a reusable module rather than a standalone script.

## 14. Limitations

- The analysis is based on a single month's dataset.
- Results depend on the quality and completeness of the source data.
- The project was developed in a local Spark environment rather than a production distributed cluster.
- The findings describe observed patterns and do not establish causal relationships.

## 15. Conclusion

The CityRide project demonstrates an end-to-end Big Data analytics workflow using PySpark, Apache Spark, Spark SQL and Power BI.

Millions of taxi trip records were explored, cleaned, transformed, enriched and analysed to produce meaningful insights into urban taxi demand, route popularity, revenue distribution and payment trends.

The project demonstrates practical knowledge of Big Data processing, data engineering concepts, analytical SQL and business intelligence visualization.

---

**Project Name:** CityRide – Urban Taxi Trip Analytics with PySpark  
**Domain:** Big Data Analytics and Data Engineering  
**Primary Technology:** Apache Spark / PySpark  
**Visualization Tool:** Microsoft Power BI