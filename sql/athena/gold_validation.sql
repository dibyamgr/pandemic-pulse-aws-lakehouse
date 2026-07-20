-- Count the available calendar dates.
SELECT COUNT(*) AS date_count
FROM pandemic_pulse_gold.dim_date;


-- Count the available states.
SELECT COUNT(*) AS state_count
FROM pandemic_pulse_gold.dim_state;


-- Check duplicate date keys.
SELECT
    date_id,
    COUNT(*) AS record_count
FROM pandemic_pulse_gold.dim_date
GROUP BY date_id
HAVING COUNT(*) > 1;


-- Check duplicate state keys.
SELECT
    state_code,
    COUNT(*) AS record_count
FROM pandemic_pulse_gold.dim_state
GROUP BY state_code
HAVING COUNT(*) > 1;


-- Check duplicate case fact records.
SELECT
    date_id,
    state_code,
    COUNT(*) AS record_count
FROM pandemic_pulse_gold.fact_cases_state_daily
GROUP BY date_id, state_code
HAVING COUNT(*) > 1;


-- Check that calculated case metrics are non-negative.
SELECT *
FROM pandemic_pulse_gold.fact_cases_state_daily
WHERE new_cases < 0
   OR new_deaths < 0;


-- Check the positivity-rate range.
SELECT
    MIN(positivity_rate) AS minimum_rate,
    MAX(positivity_rate) AS maximum_rate
FROM pandemic_pulse_gold.fact_testing_state_daily;