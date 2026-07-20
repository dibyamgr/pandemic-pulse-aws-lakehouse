-- Top five states by new cases on an available date
SELECT
    d.full_date,
    s.state_name,
    f.new_cases
FROM pandemic_pulse_gold.fact_cases_state_daily f
JOIN pandemic_pulse_gold.dim_date d
    ON d.date_id = f.date_id
JOIN pandemic_pulse_gold.dim_state s
    ON s.state_code = f.state_code
WHERE d.full_date = DATE '2020-01-30'
ORDER BY f.new_cases DESC
LIMIT 5;

-- Seven day moving average
SELECT
    d.full_date,
    f.state_code,
    f.new_cases,

    AVG(f.new_cases) OVER (
        PARTITION BY f.state_code
        ORDER BY d.full_date
        ROWS BETWEEN 6 PRECEDING
        AND CURRENT ROW
    ) AS seven_day_average

FROM "pandemic_pulse_gold"."fact_cases_state_daily" f

JOIN "pandemic_pulse_gold"."dim_date" d
    ON d.date_id = f.date_id

WHERE f.state_code = 'NY'

ORDER BY d.full_date;

--Cases compared with testing
SELECT
    d.full_date,
    c.state_code,
    c.new_cases,
    t.new_tests,
    ROUND(t.positivity_rate * 100, 2)

FROM "pandemic_pulse_gold"."fact_cases_state_daily" c

JOIN "pandemic_pulse_gold"."fact_testing_state_daily" t
    ON t.date_id = c.date_id
   AND t.state_code = c.state_code

JOIN "pandemic_pulse_gold"."dim_date" d
    ON d.date_id = c.date_id

WHERE c.state_code = 'CA'

ORDER BY d.full_date;