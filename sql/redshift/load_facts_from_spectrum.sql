-- ============================================================
-- Load partitioned fact tables through Redshift Spectrum.
--
-- Direct COPY is intentionally not used here.
--
-- The physical Parquet files contain:
--
-- fact_cases_state_daily:
--   date_id, cases_cum, deaths_cum, new_cases, new_deaths
--
-- fact_testing_state_daily:
--   date_id, tests_total_cum, tests_pos_cum,
--   tests_neg_cum, new_tests, positivity_rate
--
-- The state_code column is stored in the S3 partition folder:
--
-- state_code=WA/
-- state_code=CT/
--
-- Spectrum reads state_code from the partition metadata.
-- The INSERT statements then load complete records into the
-- internal Redshift fact tables.
-- ============================================================


-- Clear existing fact data before a full reload.
TRUNCATE TABLE covid_gold.fact_cases_state_daily;
TRUNCATE TABLE covid_gold.fact_testing_state_daily;


-- ============================================================
-- Load daily cases fact
-- ============================================================

INSERT INTO covid_gold.fact_cases_state_daily (
    date_id,
    state_code,
    cases_cum,
    deaths_cum,
    new_cases,
    new_deaths
)
SELECT
    CAST(date_id AS INTEGER),
    CAST(state_code AS VARCHAR(2)),
    CAST(cases_cum AS BIGINT),
    CAST(deaths_cum AS BIGINT),
    CAST(new_cases AS BIGINT),
    CAST(new_deaths AS BIGINT)
FROM spectrum_covid.fact_cases_state_daily;


-- ============================================================
-- Load daily testing fact
-- ============================================================

INSERT INTO covid_gold.fact_testing_state_daily (
    date_id,
    state_code,
    tests_total_cum,
    tests_pos_cum,
    tests_neg_cum,
    new_tests,
    positivity_rate
)
SELECT
    CAST(date_id AS INTEGER),
    CAST(state_code AS VARCHAR(2)),
    CAST(tests_total_cum AS BIGINT),
    CAST(tests_pos_cum AS BIGINT),
    CAST(tests_neg_cum AS BIGINT),
    CAST(new_tests AS BIGINT),
    CAST(positivity_rate AS DOUBLE PRECISION)
FROM spectrum_covid.fact_testing_state_daily;


-- Refresh optimizer statistics after loading.
ANALYZE covid_gold.fact_cases_state_daily;
ANALYZE covid_gold.fact_testing_state_daily;