with deduped as (
    select * from {{ ref('int_jobs_deduped') }}
)

select *
from deduped
where snapshot_date = (select max(snapshot_date) from deduped)
