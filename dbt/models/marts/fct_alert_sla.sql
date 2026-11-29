-- One row per alert: detection -> disposition time and SLA breach by severity (open cases breach as of build time).
with sla as (
    select severity, sla_hours::integer as sla_hours
    from (values ('CRITICAL', 4), ('HIGH', 24), ('MEDIUM', 72)) as t (severity, sla_hours)
),
as_of as (select (current_timestamp at time zone 'UTC')::timestamp as ts)

select
    a.alert_id,
    a.rule_id,
    a.rule_version,
    a.severity,
    a.customer_id,
    a.detected_at,
    c.case_id,
    coalesce(c.status, 'NOT_IN_CASE_MGMT') as case_status,
    c.final_disposition,
    c.closed_at,
    s.sla_hours,
    round(date_diff('second', a.detected_at, coalesce(c.closed_at, as_of.ts)) / 3600.0, 3)::decimal(18, 3) as hours_open,
    coalesce(c.closed_at, as_of.ts) > a.detected_at + to_hours(s.sla_hours) as sla_breached,
    as_of.ts as as_of
from {{ ref('stg_alerts') }} as a
inner join sla as s on s.severity = a.severity
left join {{ ref('stg_cases_current') }} as c on c.alert_id = a.alert_id
cross join as_of
