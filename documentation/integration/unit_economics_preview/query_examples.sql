-- Typed charge-level input for the calculation module.
SELECT source_file_id, logical_record_ordinal, usage_date, provider_name,
       billing_account_id, resource_id, billing_currency, effective_cost
FROM mart.unit_economics_billing_input
WHERE eligibility_status = 'ready'
ORDER BY source_file_id, logical_record_ordinal;

-- All-record reconciliation, with NULL currency in its own bucket.
SELECT billing_currency, count(*) AS charges, count(effective_cost) AS known_effective,
       sum(effective_cost) AS total_effective, sum(billed_cost) AS total_billed
FROM mart.unit_economics_billing_input
GROUP BY billing_currency
ORDER BY billing_currency NULLS LAST;

SELECT eligibility_status, eligibility_reason, count(*) AS charges
FROM mart.unit_economics_billing_input
GROUP BY eligibility_status, eligibility_reason
ORDER BY eligibility_status, eligibility_reason;

-- Daily eligible cost at the usage-date, provider, account, service and currency grain.
SELECT usage_date, provider_name, billing_account_id, service_name, billing_currency,
       count(*) AS charge_count,
       sum(effective_cost) AS total_effective,
       sum(billed_cost) AS total_billed
FROM mart.unit_economics_billing_input
WHERE eligibility_status = 'ready'
GROUP BY usage_date, provider_name, billing_account_id, service_name, billing_currency
ORDER BY usage_date, provider_name, billing_account_id, service_name, billing_currency;
