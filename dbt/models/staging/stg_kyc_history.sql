-- Complete KYC tier history (business-valid time) as captured from core.kyc_history.
select distinct
    (j -> 'after' ->> 'kyc_event_id')::bigint as kyc_event_id,
    j -> 'after' ->> 'customer_id' as customer_id,
    j -> 'after' ->> 'kyc_tier' as kyc_tier,
    ((j -> 'after' ->> 'valid_from')::timestamptz at time zone 'UTC') as valid_from,
    j -> 'after' ->> 'reason' as reason
from (select value::json as j from {{ source('raw', 'cdc_kyc_history') }})
where j ->> 'op' in ('r', 'c')
