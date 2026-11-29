-- Input to the KYC-tier SCD2 snapshot: one row per customer, updated_at moves only when the tier changes.
select customer_id, kyc_tier, updated_at from {{ ref('stg_customers_current') }}
