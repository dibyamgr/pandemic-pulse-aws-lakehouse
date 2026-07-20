-- Check the date and number of case records
SELECT
    MIN(full_date) AS minimum_date,
    MAX(full_date) AS maximum_date,
    COUNT(*) AS total_rows
FROM pandemic_pulse_silver.cases_standarized;

-- Count testing records for every state
SELECT
    state_code,
    COUNT(*) AS available_days
FROM pandemic_pulse_silver.testing_standarized
GROUP BY state_code
ORDER BY state_code;

-- Find records that are missing state information
SELECT COUNT(*) AS missing_states
FROM pandemic_pulse_silver.cases_standarized
WHERE state_code IS NULL
    OR state_code IS NULL;

c
SELECT
    full_date,
    state_code,
    COUNT(*) AS record_count
FROM pandemic_pulse_silver.cases_standarized
GROUP BY full_date, state_code
HAVING COUNT(*) > 1;

