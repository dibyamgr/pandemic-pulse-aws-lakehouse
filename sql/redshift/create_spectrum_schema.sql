-- ============================================================
-- Load unpartitioned dimension tables directly from S3.
--
-- dim_date and dim_state are not partitioned, so all expected
-- columns are physically present inside their Parquet files.
--
-- Direct COPY is therefore appropriate for these tables.
-- ============================================================


-- Clear existing dimension data before a full reload.
TRUNCATE TABLE covid_gold.dim_date;
TRUNCATE TABLE covid_gold.dim_state;


-- Load date dimension from unpartitioned Parquet files.
COPY covid_gold.dim_date
FROM
's3://pandemic-pulse-dibya-analytics/covid/gold/dim_date/'
IAM_ROLE
'arn:aws:iam::<ACCOUNT_ID>:role/PandemicPulseRedshiftRole'
FORMAT AS PARQUET;


-- Load state dimension from unpartitioned Parquet files.
COPY covid_gold.dim_state
FROM
's3://pandemic-pulse-dibya-analytics/covid/gold/dim_state/'
IAM_ROLE
'arn:aws:iam::<ACCOUNT_ID>:role/PandemicPulseRedshiftRole'
FORMAT AS PARQUET;