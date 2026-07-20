-- ============================================================
-- Validate the Redshift warehouse load.
-- ============================================================


-- Check row counts for all warehouse tables.
SELECT
    'dim_date' AS table_name,
    COUNT(*) AS row_count
FROM covid_gold.dim_date

UNION ALL

SELECT
    'dim_state',
    COUNT(*)
FROM covid_gold.dim_state

UNION ALL

SELECT
    'fact_cases_state_daily',
    COUNT(*)
FROM covid_gold.fact_cases_state_daily

UNION ALL

SELECT
    'fact_testing_state_daily',
    COUNT(*)
FROM covid_gold.fact_testing_state_daily;


-- Check duplicate date dimension keys.
SELECT
    date_id,
    COUNT(*) AS duplicate_count
FROM covid_gold.dim_date
GROUP BY date_id
HAVING COUNT(*) > 1;


-- Check duplicate state dimension keys.
SELECT
    state_code,
    COUNT(*) AS duplicate_count
FROM covid_gold.dim_state
GROUP BY state_code
HAVING COUNT(*) > 1;


-- Check duplicate case fact records.
SELECT
    date_id,
    state_code,
    COUNT(*) AS duplicate_count
FROM covid_gold.fact_cases_state_daily
GROUP BY date_id, state_code
HAVING COUNT(*) > 1;


-- Check duplicate testing fact records.
SELECT
    date_id,
    state_code,
    COUNT(*) AS duplicate_count
FROM covid_gold.fact_testing_state_daily
GROUP BY date_id, state_code
HAVING COUNT(*) > 1;


-- Confirm no invalid positivity rates were loaded.
SELECT
    COUNT(*) AS invalid_positivity_rates
FROM covid_gold.fact_testing_state_daily
WHERE positivity_rate IS NOT NULL
  AND (
      positivity_rate < 0
      OR positivity_rate > 1
  );


-- Preview the final joined warehouse data.
SELECT
    d.full_date,
    s.state_name,
    c.cases_cum,
    c.new_cases,
    c.deaths_cum,
    c.new_deaths,
    t.tests_total_cum,
    t.new_tests,
    ROUND(t.positivity_rate * 100, 2) AS positivity_rate_percent
FROM covid_gold.fact_cases_state_daily c

JOIN covid_gold.dim_date d
    ON d.date_id = c.date_id

JOIN covid_gold.dim_state s
    ON s.state_code = c.state_code

JOIN covid_gold.fact_testing_state_daily t
    ON t.date_id = c.date_id
   AND t.state_code = c.state_code

WHERE t.tests_total_cum IS NOT NULL
  AND t.tests_total_cum > 0
  AND t.new_tests IS NOT NULL
  AND t.positivity_rate IS NOT NULL
  AND c.cases_cum IS NOT NULL

ORDER BY
    d.full_date DESC,
    c.new_cases DESC

LIMIT 100;