-- Custom point-in-time correctness test for dim_customer_risk_360. Returns offending rows:
--  1. per customer the validity intervals tile time: each valid_to equals the next valid_from, one open row;
--  2. as of every KYC change instant in the source history, the dimension reports exactly that tier.
with d as (select * from {{ ref('dim_customer_risk_360') }}),

tiling as (
    select customer_id, valid_from, 'interval gap or overlap' as problem
    from (select *, lead(valid_from) over (partition by customer_id order by valid_from) as next_from from d)
    where valid_to is distinct from next_from
),

open_rows as (
    select customer_id, null::timestamp as valid_from, 'open intervals <> 1' as problem
    from d group by customer_id having count(*) filter (where valid_to is null) <> 1
),

kyc_changes as (
    select customer_id, valid_from, kyc_tier from {{ ref('stg_kyc_history') }}
    qualify row_number() over (partition by customer_id, valid_from order by kyc_event_id desc) = 1
),

as_of as (
    select k.customer_id, k.valid_from, 'tier as of change instant is wrong' as problem
    from kyc_changes as k
    left join d on d.customer_id = k.customer_id
        and d.valid_from <= k.valid_from and (d.valid_to is null or d.valid_to > k.valid_from)
    where d.kyc_tier is distinct from k.kyc_tier
)

select * from tiling union all select * from open_rows union all select * from as_of
