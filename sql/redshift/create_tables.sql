-- =========================================================
-- PandemicPulse Redshift warehouse tables
-- These schemas match the Spark Gold Parquet schemas.
-- =========================================================


-- Create the project schema.
CREATE SCHEMA IF NOT EXISTS covid_gold;


-- =========================================================
-- 1. Date dimension
--
-- Expected Parquet order:
-- date_id, full_date, year, month, day, dow, is_weekend
-- =========================================================

CREATE TABLE IF NOT EXISTS covid_gold.dim_date (
    date_id       INTEGER,
    full_date     DATE,
    year          INTEGER,
    month         INTEGER,
    day           INTEGER,
    dow           INTEGER,
    is_weekend    BOOLEAN
)
SORTKEY (date_id);


-- =========================================================
-- 2. State dimension
--
-- Expected Parquet order:
-- state_code, state_name
-- =========================================================

CREATE TABLE IF NOT EXISTS covid_gold.dim_state (
    state_code    VARCHAR(2),
    state_name    VARCHAR(64)
)
DISTSTYLE ALL;


-- =========================================================
-- 3. Daily cases fact
--
-- Expected Parquet order:
-- date_id, state_code, cases_cum, deaths_cum,
-- new_cases, new_deaths
-- =========================================================

CREATE TABLE IF NOT EXISTS covid_gold.fact_cases_state_daily (
    date_id       INTEGER,
    state_code    VARCHAR(2),
    cases_cum     BIGINT,
    deaths_cum    BIGINT,
    new_cases     BIGINT,
    new_deaths    BIGINT
)
DISTKEY (state_code)
SORTKEY (date_id, state_code);


-- =========================================================
-- 4. Daily testing fact
--
-- Expected Parquet order:
-- date_id, state_code, tests_total_cum, tests_pos_cum,
-- tests_neg_cum, new_tests, positivity_rate
-- =========================================================

CREATE TABLE IF NOT EXISTS covid_gold.fact_testing_state_daily (
    date_id           INTEGER,
    state_code        VARCHAR(2),
    tests_total_cum   BIGINT,
    tests_pos_cum     BIGINT,
    tests_neg_cum     BIGINT,
    new_tests         BIGINT,
    positivity_rate   DOUBLE PRECISION
)
DISTKEY (state_code)
SORTKEY (date_id, state_code);