-- ============================================================
-- PandemicPulse Redshift warehouse schema
--
-- This script creates the internal Redshift tables used for
-- analytics and reporting.
--
-- Dimension tables:
--   - dim_date
--   - dim_state
--
-- Fact tables:
--   - fact_cases_state_daily
--   - fact_testing_state_daily
-- ============================================================


CREATE SCHEMA IF NOT EXISTS covid_gold;


-- Remove old tables so incompatible schemas do not remain.
DROP TABLE IF EXISTS covid_gold.fact_testing_state_daily;
DROP TABLE IF EXISTS covid_gold.fact_cases_state_daily;
DROP TABLE IF EXISTS covid_gold.dim_state;
DROP TABLE IF EXISTS covid_gold.dim_date;


-- ============================================================
-- Date dimension
-- Stores calendar attributes used by both fact tables.
-- ============================================================

CREATE TABLE covid_gold.dim_date (
    date_id       INTEGER,
    full_date     DATE,
    year          INTEGER,
    month         INTEGER,
    day           INTEGER,
    dow           INTEGER,
    is_weekend    BOOLEAN
)
SORTKEY (date_id);


-- ============================================================
-- State dimension
-- Stores the standardized US state code and state name.
-- ============================================================

CREATE TABLE covid_gold.dim_state (
    state_code    VARCHAR(2),
    state_name    VARCHAR(100)
)
DISTSTYLE ALL;


-- ============================================================
-- Daily cases fact table
-- Stores cumulative and newly reported cases and deaths.
-- ============================================================

CREATE TABLE covid_gold.fact_cases_state_daily (
    date_id       INTEGER,
    state_code    VARCHAR(2),
    cases_cum     BIGINT,
    deaths_cum    BIGINT,
    new_cases     BIGINT,
    new_deaths    BIGINT
)
DISTKEY (state_code)
SORTKEY (date_id, state_code);


-- ============================================================
-- Daily testing fact table
-- Stores cumulative tests, daily tests, and positivity rate.
-- ============================================================

CREATE TABLE covid_gold.fact_testing_state_daily (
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