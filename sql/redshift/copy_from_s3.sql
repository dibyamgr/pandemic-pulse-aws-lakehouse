-- =========================================================
-- Load Redshift-ready Parquet files from Amazon S3.
--
-- The IAM role must be attached to your Redshift namespace.
-- =========================================================
COPY covid_gold.dim_date
FROM
's3://pandemic-pulse-dibya-analytics/covid/gold/dim_date/'
IAM_ROLE
'arn:aws:iam::732107786647:role/redshift_admin'
FORMAT AS PARQUET;


-- Load the state dimension.
COPY covid_gold.dim_state
FROM
's3://pandemic-pulse-dibya-analytics/covid/gold/dim_state/'
IAM_ROLE
'arn:aws:iam::732107786647:role/redshift_admin'
FORMAT AS PARQUET;


-- Load daily case facts.
COPY covid_gold.fact_cases_state_daily
FROM
's3://pandemic-pulse-dibya-analytics/covid/gold/fact_cases_state_daily/'
IAM_ROLE
'arn:aws:iam::732107786647:role/redshift_admin'
FORMAT AS PARQUET;


-- Load daily testing facts.
COPY covid_gold.fact_testing_state_daily
FROM
's3://pandemic-pulse-dibya-analytics/covid/gold/fact_testing_state_daily/'
IAM_ROLE
'arn:aws:iam::732107786647:role/redshift_admin'
FORMAT AS PARQUET;


-- Refresh statistics used by the query optimizer.
ANALYZE covid_gold.dim_date;
ANALYZE covid_gold.dim_state;
ANALYZE covid_gold.fact_cases_state_daily;
ANALYZE covid_gold.fact_testing_state_daily;