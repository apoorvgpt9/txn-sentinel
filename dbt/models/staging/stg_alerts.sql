-- Alerts from the stream job. alert_id is a content hash, so a replayed alert is the same row (keep first).
with src as (
    select value::json as j, kafka_ts_ms
    from {{ source('raw', 'alerts_v1') }}
)
select
    j ->> 'alert_id' as alert_id,
    j ->> 'rule_id' as rule_id,
    j ->> 'rule_version' as rule_version,
    j ->> 'severity' as severity,
    j ->> 'account_id' as account_id,
    j ->> 'customer_id' as customer_id,
    j ->> 'kyc_tier' as kyc_tier,
    from_json(j -> 'evidence_txn_ids', '["VARCHAR"]') as evidence_txn_ids,
    ((j ->> 'last_event_time')::timestamptz at time zone 'UTC') as last_event_time,
    ((j ->> 'detected_at')::timestamptz at time zone 'UTC') as detected_at
from src
qualify row_number() over (partition by j ->> 'alert_id' order by kafka_ts_ms) = 1
