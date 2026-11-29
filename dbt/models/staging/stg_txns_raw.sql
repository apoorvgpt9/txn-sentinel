-- Typed payment events incl. evaluation labels. Kafka redeliveries (same partition+offset) are collapsed;
-- distinct messages that reuse a txn_id are kept on purpose so the unique test can catch them.
with src as (
    select *, value::json as j
    from {{ source('raw', 'txns_raw') }}
    qualify row_number() over (partition by "partition", "offset" order by kafka_ts_ms) = 1
)
select
    j ->> 'txn_id' as txn_id,
    epoch_ms((j ->> 'event_ts')::bigint) as event_time,
    j ->> 'account_id' as account_id,
    j ->> 'channel' as channel,
    (j ->> 'amount')::decimal(12, 2) as amount,
    j ->> 'payee_id' as payee_id,
    j ->> 'city' as city,
    coalesce((j ->> 'is_injected_fraud')::boolean, false) as is_injected_fraud,
    j ->> 'injected_pattern' as injected_pattern,
    epoch_ms(kafka_ts_ms) as landed_at
from src
