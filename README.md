# E-Commerce Data Engineering Pipeline
## Real-World Project — Python · SQL Server · PySpark · Databricks

---

## What This Project Is
A complete, production-style Data Engineering pipeline that processes
daily e-commerce data using the Medallion Architecture (Bronze → Silver → Gold).

**Data flows like this:**
```
Source System (e-commerce website)
        ↓
Raw CSV files (daily dump)
        ↓
BRONZE — exact copy in Parquet + metadata
        ↓
SILVER — cleaned, validated, deduplicated
        ↓
GOLD — aggregated, business-ready summaries
        ↓
SQL Server (staging tables + Gold views)
        ↓
Power BI / Tableau Dashboard
```

---

## Project Structure
```
ecommerce_de/
├── raw_data/
│   └── generate_raw_data.py      # Generate fake CSV files
├── bronze/
│   └── bronze_loader.py          # Load CSVs to Parquet
├── silver/
│   └── silver_transformer.py     # Clean and validate data
├── gold/
│   └── gold_aggregator.py        # Build business summaries
├── utils/
│   ├── logger.py                 # Structured JSON logging
│   ├── data_quality.py           # Data quality profiling report
│   ├── error_handler.py          # Error logging and alerting
│   └── sql_loader.py             # Load Silver to SQL Server
├── sql/
│   ├── 01_create_database.sql    # Create SQL Server tables
│   ├── 02_gold_views.sql         # Create reporting views
│   └── 03_useful_queries.sql     # Business queries for reports
├── notebooks/
│   └── databricks_pyspark_pipeline.py  # Same pipeline in PySpark
└── run_pipeline.py               # Master runner
```

---

## How to Run

### 1. Install dependencies
```bash
pip install pandas faker pyarrow pyodbc
```

### 2. Generate raw data
```bash
python raw_data/generate_raw_data.py
```

### 3. Run the full pipeline
```bash
python run_pipeline.py
```

### 4. Check data quality
```bash
python utils/data_quality.py
```

### 5. Load to SQL Server (optional)
Update SQL_CONN in utils/sql_loader.py with your server details, then:
```bash
python utils/sql_loader.py
```

---

## What Data Is Generated
| File | Rows | Description |
|------|------|-------------|
| customers_YYYYMMDD.csv | 200 | Customer master data |
| products_YYYYMMDD.csv | 50 | Product catalogue |
| orders_YYYYMMDD.csv | 500 | Purchase transactions |
| order_items_YYYYMMDD.csv | ~1,540 | Line items per order |

---

## Data Quality Issues (Intentional — for you to fix!)
The raw data contains real-world quality problems:
- Ages of -5, 200, and NULL
- email_verified values: 'yes', 'YES', 'No', None (inconsistent)
- price_currency: 'INR', 'inr', 'Inr', None (inconsistent casing)
- total_amount: NULL values and negative numbers
- discount_code: empty strings and whitespace
- discount_pct: -5 (invalid — cannot be negative)

---

## Tech Stack
| Layer | Local | Databricks |
|-------|-------|------------|
| Language | Python (pandas) | Python (PySpark) |
| Storage | Parquet files | Delta Lake tables |
| Database | Microsoft SQL Server | Azure Synapse Analytics |
| Orchestration | python run_pipeline.py | Databricks Workflows |
| Monitoring | CSV error log | Azure Monitor |

---

## Skills Demonstrated
- ETL Pipeline Design (Extract → Transform → Load)
- Medallion Architecture (Bronze / Silver / Gold)
- Data Quality Validation (nulls, types, ranges, duplicates)
- Python pandas (read_csv, merge, groupby, agg, to_parquet)
- Microsoft SQL Server (table design, indexes, views, window functions)
- PySpark (DataFrame API, withColumn, filter, groupBy, join, Window)
- Databricks (Delta tables, notebooks, Workflows)
- Structured Logging and Error Handling
- Star Schema design (orders/items = fact, customers/products = dimension)
