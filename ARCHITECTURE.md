
# CITYRIDE – SYSTEM ARCHITECTURE

```mermaid
flowchart TD
    A["NYC Yellow Taxi Dataset<br/>Parquet – 3.72 Million Records"]
    B["Taxi Zone Lookup<br/>CSV – 265 Records"]

    C["Apache Spark<br/>SparkSession"]
    D["Data Ingestion"]
    E["Data Exploration"]
    F["RDD Processing"]
    G["Data Cleaning<br/>3,562,442 Valid Records"]
    H["Data Transformation<br/>Date, Hour, Duration, Speed"]
    I["Zone Enrichment<br/>Pickup and Drop-off Boroughs"]
    J["PySpark Aggregations"]
    K["Spark SQL Analytics"]
    L["Window Functions<br/>Ranking, LAG, LEAD, Cumulative Sum"]

    M["Curated Data Layer<br/>Parquet Outputs"]
    N["CSV / JSON / Parquet Exports"]
    O["Power BI Dashboard"]
    P["Business Insights<br/>Demand, Routes, Revenue, Payments"]

    A --> C
    B --> C
    C --> D --> E --> F --> G --> H
    B --> I
    H --> I
    I --> J --> K --> L
    L --> M --> N --> O --> P
```
