-- Point-in-time customer risk: one row per (customer, validity interval). Query as of any instant T with
--   where valid_from <= T and (valid_to > T or valid_to is null)
-- A new interval starts at every KYC tier change, alert, or confirmed-fraud disposition. KYC tiers come from
-- the complete source history (business time), not from batch snapshots, so past instants are exact.
with kyc as (
    select
        customer_id,
        kyc_tier,
        valid_from,
        lead(valid_from) over (partition by customer_id order by valid_from, kyc_event_id) as valid_to
    from {{ ref('stg_kyc_history') }}
    qualify row_number() over (partition by customer_id, valid_from order by kyc_event_id desc) = 1
),

confirmed as (
    select a.customer_id, c.closed_at
    from {{ ref('stg_cases_current') }} as c
    inner join {{ ref('stg_alerts') }} as a on a.alert_id = c.alert_id
    where c.final_disposition in ('CONFIRMED_FRAUD', 'STR_FILED')
),

deltas as (
    select customer_id, valid_from as event_at, 0 as d_alerts, 0 as d_confirmed from kyc
    union all
    select customer_id, detected_at, 1, 0 from {{ ref('stg_alerts') }} where customer_id is not null
    union all
    select customer_id, closed_at, 0, 1 from confirmed
),

timeline as (
    select
        customer_id,
        event_at as valid_from,
        lead(event_at) over (partition by customer_id order by event_at) as valid_to,
        sum(d_alerts) over (partition by customer_id order by event_at rows unbounded preceding) as alerts_to_date,
        sum(d_confirmed) over (partition by customer_id order by event_at rows unbounded preceding)
            as confirmed_fraud_to_date
    from (
        select customer_id, event_at, sum(d_alerts) as d_alerts, sum(d_confirmed) as d_confirmed
        from deltas group by all
    )
)

select
    t.customer_id,
    t.valid_from,
    t.valid_to,
    k.kyc_tier,
    t.alerts_to_date::bigint as alerts_to_date,
    t.confirmed_fraud_to_date::bigint as confirmed_fraud_to_date,
    case
        when t.confirmed_fraud_to_date > 0 or k.kyc_tier = 'ENHANCED' or t.alerts_to_date >= 3 then 'HIGH'
        when k.kyc_tier = 'MIN' or t.alerts_to_date >= 1 then 'MEDIUM'
        else 'LOW'
    end as risk_band
from timeline as t
inner join kyc as k
    on k.customer_id = t.customer_id and t.valid_from >= k.valid_from and (k.valid_to is null or t.valid_from < k.valid_to)
