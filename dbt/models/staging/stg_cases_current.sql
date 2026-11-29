-- Latest state per case from the case-management change log.
select
    (j -> 'after' ->> 'case_id')::bigint as case_id,
    j -> 'after' ->> 'alert_id' as alert_id,
    j -> 'after' ->> 'status' as status,
    j -> 'after' ->> 'final_disposition' as final_disposition,
    j -> 'after' ->> 'proposed_by' as proposed_by,
    j -> 'after' ->> 'approved_by' as approved_by,
    ((j -> 'after' ->> 'closed_at')::timestamptz at time zone 'UTC') as closed_at
from (select value::json as j, "offset" from {{ source('raw', 'cdc_cases') }})
where j ->> 'op' <> 'd'
qualify row_number() over (partition by j -> 'after' ->> 'case_id' order by "offset" desc) = 1
