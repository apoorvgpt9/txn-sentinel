-- Per rule version: alert volume, precision against the generator's injected-fraud labels, and precision
-- against investigator dispositions. Labels are joined here, in batch, never in the detection path.
with alert_labels as (
    select
        a.alert_id,
        a.rule_id,
        a.rule_version,
        bool_or(coalesce(t.is_injected_fraud, false)) as on_injected_fraud
    from {{ ref('stg_alerts') }} as a, unnest(a.evidence_txn_ids) as e (txn_id)
    left join {{ ref('stg_txns_raw') }} as t on t.txn_id = e.txn_id
    group by all
)

select
    l.rule_id,
    l.rule_version,
    count(*) as alerts,
    count(*) filter (where l.on_injected_fraud) as alerts_on_injected_fraud,
    round(count(*) filter (where l.on_injected_fraud) / count(*), 4)::double as precision_vs_injected,
    count(*) filter (where c.status = 'CLOSED') as closed_cases,
    count(*) filter (where c.final_disposition in ('CONFIRMED_FRAUD', 'STR_FILED')) as confirmed_fraud_dispositions,
    round(count(*) filter (where c.final_disposition in ('CONFIRMED_FRAUD', 'STR_FILED'))
          / nullif(count(*) filter (where c.status = 'CLOSED'), 0), 4)::double as precision_vs_dispositions
from alert_labels as l
left join {{ ref('stg_cases_current') }} as c on c.alert_id = l.alert_id
group by l.rule_id, l.rule_version
