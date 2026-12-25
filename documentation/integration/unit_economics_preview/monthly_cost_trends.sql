-- Synthetic monthly cost trends for an explicit half-open reporting-date window.
WITH bounds AS (
    SELECT CAST($date_start AS DATE) AS date_start,
           CAST($date_end_exclusive AS DATE) AS date_end_exclusive
), monthly AS (
    SELECT CAST(date_trunc('month', usage_date) AS DATE) AS period_start,
           provider_name, billing_currency, count(*) AS charge_count,
           sum(effective_cost) AS total_effective, sum(billed_cost) AS total_billed
    FROM mart.unit_economics_billing_input CROSS JOIN bounds
    WHERE eligibility_status = 'ready'
      AND usage_date >= date_start AND usage_date < date_end_exclusive
    GROUP BY period_start, provider_name, billing_currency
), periods AS (
    SELECT *, CAST(period_start + INTERVAL '1 month' AS DATE) AS period_end_exclusive
    FROM monthly
)
SELECT period_start, period_end_exclusive, provider_name, billing_currency, charge_count,
       total_effective, total_billed,
       date_start > period_start OR date_end_exclusive < period_end_exclusive AS is_partial_period
FROM periods CROSS JOIN bounds
ORDER BY period_start, provider_name, billing_currency;
