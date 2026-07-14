# PandemicPulse — AWS COVID-19 Analytics Lakehouse

![AWS](https://img.shields.io/badge/AWS-Cloud-orange)
![PySpark](https://img.shields.io/badge/PySpark-ETL-blue)
![Amazon S3](https://img.shields.io/badge/Amazon%20S3-Data%20Lake-green)
![AWS Glue](https://img.shields.io/badge/AWS%20Glue-Serverless%20ETL-purple)
![Amazon Athena](https://img.shields.io/badge/Amazon%20Athena-SQL-yellow)
![Amazon Redshift](https://img.shields.io/badge/Amazon%20Redshift-Data%20Warehouse-red)
![Amazon QuickSight](https://img.shields.io/badge/Amazon%20QuickSight-BI-blue)

## Overview

**PandemicPulse** is an end-to-end AWS data engineering and analytics project that processes public COVID-19 datasets using a Bronze–Silver–Gold lakehouse architecture.

The platform ingests raw state-level cases, deaths, and testing data into Amazon S3, transforms it using AWS Glue and PySpark, registers datasets in the AWS Glue Data Catalog, validates them with Amazon Athena, loads analytics-ready tables into Amazon Redshift Serverless, and supports dashboard visualization through Amazon QuickSight.

This project demonstrates practical experience in cloud data engineering, ETL development, dimensional modelling, distributed data processing, data quality validation, and business intelligence.

---

## Architecture

![PandemicPulse AWS Architecture](docs/images/Architecture_diagram.png)

---

## AWS Services

| Service                    | Purpose                                    |
| -------------------------- | ------------------------------------------ |
| Amazon S3                  | Stores Bronze, Silver and Gold datasets    |
| AWS Glue                   | Runs serverless PySpark ETL jobs           |
| AWS Glue Crawlers          | Detects schemas and partitions             |
| AWS Glue Data Catalog      | Stores table metadata                      |
| Amazon Athena              | Queries Parquet data directly in S3        |
| Amazon Redshift Serverless | Hosts the final analytics warehouse        |
| Amazon QuickSight          | Creates dashboards and visualizations      |
| AWS IAM                    | Controls service permissions               |
| Amazon CloudWatch          | Stores Glue job logs and execution metrics |

---

## Data Sources

The project processes three primary datasets:

### State cases and deaths

```text
nytimes/us_states.csv
```

Important fields:

```text
date
state
cases
deaths
```

### State testing data

```text
covid_tracking/states_daily.csv
```

Important fields:

```text
date
state
positive
negative
totalTestResults
```

### State reference data

```text
static/states_abv.csv
```

Important fields:

```text
abbr
name
```

The state reference dataset maps full state names such as `New York` to abbreviations such as `NY`.

---

## Data Lake Layers

### Bronze

The Bronze layer stores original source files without applying business transformations.

```text
s3://<bucket>/pandemic-pulse/bronze/
├── nytimes/
├── covid_tracking/
└── static/
```

### Silver

The Silver layer contains cleaned and standardized Parquet datasets.

Transformations include:

* Date normalization
* State name and abbreviation mapping
* Numeric type conversion
* Null record removal
* Duplicate removal
* Parquet conversion
* State and date partitioning

```text
s3://<bucket>/pandemic-pulse/silver/
├── cases_standardized/
└── testing_standardized/
```

### Gold

The Gold layer contains analytics-ready dimension and fact tables.

```text
s3://<bucket>/pandemic-pulse/gold/
├── dim_date/
├── dim_state/
├── fact_cases_state_daily/
└── fact_testing_state_daily/
```

---

## Dimensional Model

### `dim_date`

| Column       | Description                          |
| ------------ | ------------------------------------ |
| `date_id`    | Date identifier in `YYYYMMDD` format |
| `full_date`  | Calendar date                        |
| `year`       | Calendar year                        |
| `month`      | Calendar month                       |
| `day`        | Day of month                         |
| `dow`        | Day of week                          |
| `is_weekend` | Weekend indicator                    |

### `dim_state`

| Column       | Description                      |
| ------------ | -------------------------------- |
| `state_code` | Two-character state abbreviation |
| `state_name` | Full state name                  |

### `fact_cases_state_daily`

| Column       | Description                |
| ------------ | -------------------------- |
| `date_id`    | Foreign key to `dim_date`  |
| `state_code` | Foreign key to `dim_state` |
| `cases_cum`  | Cumulative cases           |
| `deaths_cum` | Cumulative deaths          |
| `new_cases`  | Daily new cases            |
| `new_deaths` | Daily new deaths           |

### `fact_testing_state_daily`

| Column            | Description                           |
| ----------------- | ------------------------------------- |
| `date_id`         | Foreign key to `dim_date`             |
| `state_code`      | Foreign key to `dim_state`            |
| `tests_total_cum` | Cumulative test results               |
| `tests_pos_cum`   | Cumulative positive tests             |
| `tests_neg_cum`   | Cumulative negative tests             |
| `new_tests`       | Daily new tests                       |
| `positivity_rate` | Positive tests divided by total tests |

---

## Repository Structure

```text
pandemic-pulse-aws-lakehouse/
│
├── README.md
├── requirements.txt
│
├── config/
│   ├── dev.json
│   └── prod.json
│
├── data/
│   └── sample/
│
├── src/
│   ├── common/
│   ├── silver/
│   ├── gold/
│   └── quality/
│
├── glue/
│   ├── silver_glue_entrypoint.py
│   └── gold_glue_entrypoint.py
│
├── sql/
│   ├── athena/
│   ├── redshift/
│   └── analytics/
│
├── tests/
│
├── infrastructure/
│   ├── cloudformation/
│   └── terraform/
│
├── docs/
│   ├── architecture.png
│   ├── architecture.md
│   └── data-dictionary.md
│
└── screenshots/
    ├── s3/
    ├── glue/
    ├── athena/
    ├── redshift/
    └── quicksight/
```

---

## ETL Workflow

### Bronze to Silver

The Silver Glue job:

1. Reads raw CSV files from Amazon S3.
2. Standardizes date formats.
3. Normalizes state names and abbreviations.
4. Converts numeric fields to appropriate data types.
5. Removes invalid and duplicate records.
6. Writes partitioned Parquet files to the Silver layer.

Silver partitions:

```text
state_code
year
month
day
```

### Silver to Gold

The Gold Glue job:

1. Reads standardized Silver datasets.
2. Builds date and state dimensions.
3. Calculates daily cases and deaths using Spark window functions.
4. Calculates daily tests.
5. Calculates positivity rates.
6. Writes analytics-ready dimension and fact tables.

Gold fact tables are partitioned by:

```text
state_code
```

---

## Core PySpark Calculations

### Daily cases

```python
new_cases = cases_cum - previous_day_cases_cum
```

### Daily deaths

```python
new_deaths = deaths_cum - previous_day_deaths_cum
```

### Daily tests

```python
new_tests = tests_total_cum - previous_day_tests_total_cum
```

### Positivity rate

```python
positivity_rate = tests_pos_cum / tests_total_cum
```

Negative daily values caused by source-data corrections are converted to zero.

---

## Example Analytics Queries

### Top states by new cases

```sql
SELECT
    d.full_date,
    s.state_name,
    f.new_cases
FROM covid_gold.fact_cases_state_daily f
JOIN covid_gold.dim_date d
    ON d.date_id = f.date_id
JOIN covid_gold.dim_state s
    ON s.state_code = f.state_code
WHERE f.date_id = 20200515
ORDER BY f.new_cases DESC
LIMIT 5;
```

### Seven-day moving average

```sql
SELECT
    d.full_date,
    f.state_code,
    f.new_cases,
    AVG(f.new_cases) OVER (
        PARTITION BY f.state_code
        ORDER BY d.full_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS seven_day_average
FROM covid_gold.fact_cases_state_daily f
JOIN covid_gold.dim_date d
    ON d.date_id = f.date_id
WHERE f.state_code = 'NY'
ORDER BY d.full_date;
```

### Cases versus testing

```sql
SELECT
    d.full_date,
    c.state_code,
    c.new_cases,
    t.new_tests,
    t.positivity_rate
FROM covid_gold.fact_cases_state_daily c
JOIN covid_gold.fact_testing_state_daily t
    ON t.date_id = c.date_id
   AND t.state_code = c.state_code
JOIN covid_gold.dim_date d
    ON d.date_id = c.date_id
WHERE c.state_code = 'CA'
ORDER BY d.full_date;
```

### States with the highest cumulative cases

```sql
SELECT
    s.state_name,
    MAX(f.cases_cum) AS cumulative_cases
FROM covid_gold.fact_cases_state_daily f
JOIN covid_gold.dim_state s
    ON s.state_code = f.state_code
GROUP BY s.state_name
ORDER BY cumulative_cases DESC
LIMIT 10;
```

---

## Data Quality Checks

The pipeline validates:

* Required source files
* Required columns
* Valid dates
* Valid state mappings
* Numeric data types
* Duplicate state-date records
* Negative daily metrics
* Dimension-key uniqueness
* Fact-table key uniqueness
* Missing dimension references
* Athena and Redshift row-count consistency

---

## Dashboard Metrics

The QuickSight dashboard can include:

### KPI cards

* Total cases
* Total deaths
* Total tests
* Positivity rate

### Visualizations

* Daily cases trend
* Seven-day moving average
* Daily testing trend
* Cases versus testing
* Top states by cases
* Top states by deaths
* State-level geographic map

### Filters

* State
* Date range
* Year
* Month
* Weekend or weekday

---

## Running the Project

### 1. Upload Bronze datasets

Upload the source CSV files to:

```text
s3://<bucket>/pandemic-pulse/bronze/
```

### 2. Run the Silver Glue job

```text
pandemic-pulse-silver-job
```

### 3. Run the Silver crawler

```text
pandemic-pulse-silver-crawler
```

### 4. Validate Silver tables in Athena

Run the SQL files in:

```text
sql/athena/
```

### 5. Run the Gold Glue job

```text
pandemic-pulse-gold-job
```

### 6. Run the Gold crawler

```text
pandemic-pulse-gold-crawler
```

### 7. Load Gold tables into Redshift

Run the SQL files in:

```text
sql/redshift/
```

### 8. Create the QuickSight dashboard

Connect QuickSight to the Redshift Gold schema.

---

## Testing

Install dependencies:

```bash
pip install -r requirements.txt
```

Run tests:

```bash
pytest tests/ -v
```

Tests cover:

* Date parsing
* State normalization
* Daily case calculations
* Daily death calculations
* Daily testing calculations
* Positivity rate calculations
* Duplicate removal
* Dimension uniqueness
* Data quality rules

---

## Screenshots

Project execution evidence is stored under:

```text
screenshots/
```

Recommended screenshots:

* S3 Bronze files
* Silver Parquet partitions
* Gold tables
* Successful Glue jobs
* Glue Data Catalog tables
* Athena validation queries
* Redshift schema
* Redshift load results
* QuickSight dashboard

---

## Key Engineering Decisions

### Parquet storage

Silver and Gold datasets use Apache Parquet for typed, column-oriented analytical storage.

### Partitioning

Partitioning reduces unnecessary data scans and improves Athena query performance.

### Star schema

Dimension and fact tables simplify analytical queries and dashboard development.

### Serverless architecture

AWS Glue, Athena and Redshift Serverless reduce infrastructure-management overhead.

### Modular codebase

Transformation logic is separated into reusable Silver, Gold, common and quality modules.

---

## Future Enhancements

* Automate ingestion with Amazon EventBridge
* Orchestrate jobs using AWS Glue Workflows
* Add AWS Step Functions
* Add SNS failure notifications
* Add CloudWatch alarms
* Implement incremental processing
* Add Glue Data Quality rules
* Add Apache Iceberg tables
* Provision resources using Terraform
* Add CI/CD with GitHub Actions
* Add automated QuickSight refreshes
* Add cost-monitoring dashboards

---

## Skills Demonstrated

```text
AWS
Amazon S3
AWS Glue
PySpark
Spark SQL
Amazon Athena
Amazon Redshift Serverless
Amazon QuickSight
AWS IAM
Amazon CloudWatch
Apache Parquet
ETL
Data Lakes
Lakehouse Architecture
Bronze–Silver–Gold Architecture
Data Quality
Partitioning
Window Functions
Star Schema
Dimensional Modelling
Cloud Data Warehousing
Business Intelligence
```

---

## Project Status

| Component                | Status   |
| ------------------------ | -------- |
| Bronze ingestion         | Complete |
| Silver transformation    | Complete |
| Silver Athena validation | Complete |
| Gold star schema         | Complete |
| Gold Athena validation   | Complete |
| Redshift integration     | Complete |
| QuickSight dashboard     | Complete |
| Pipeline automation      | Planned  |

---

## Author

**Dibya Rani Saru Magar**

Software Engineer | Full-Stack Developer | Data Engineering Enthusiast

---

## License

This project is intended for educational and portfolio purposes. The original datasets remain subject to their respective providers’ licences and terms.
