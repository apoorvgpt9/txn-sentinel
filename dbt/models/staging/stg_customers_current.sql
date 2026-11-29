-- Latest state per customer from the Debezium change log (tokens only; raw PII is excluded at capture).
select
    j -> 'after' ->> 'customer_id' as customer_id,
    j -> 'after' ->> 'kyc_tier' as kyc_tier,
    j -> 'after' ->> 'home_city' as home_city,
    j -> 'after' ->> 'name_token' as name_token,
    j -> 'after' ->> 'phone_token' as phone_token,
    ((j -> 'after' ->> 'updated_at')::timestamptz at time zone 'UTC') as updated_at
from (select value::json as j, "offset" from {{ source('raw', 'cdc_customers') }})
where j ->> 'op' <> 'd'
qualify row_number() over (partition by j -> 'after' ->> 'customer_id' order by "offset" desc) = 1
