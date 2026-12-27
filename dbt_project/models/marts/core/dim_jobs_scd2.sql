with snap_jobs_scd2 as (
    select * from {{ref('snap_jobs_scd2')}}
),

latest as (
    select max(snapshot_date) as snapshot_date
    from {{ref('int_jobs_deduped')}}
)

select
    snap.dbt_scd_id as job_sk,
    snap.job_fingerprint,
    snap.title_raw,
    snap.title_normalized,
    snap.company_name_normalized,
    snap.city_normalized,
    snap.role_category,
    snap.seniority_level,
    snap.market_segment,
    snap.salary_min_vnd_monthly,
    snap.salary_max_vnd_monthly,
    snap.salary_min_usd_monthly,
    snap.salary_max_usd_monthly,
    snap.is_salary_disclosed,
    snap.is_active_on_job_board,
    snap.is_active_on_ats,
    least(cast(snap.dbt_valid_from as date), snap.snapshot_date) as valid_from,
    case
        when dbt_valid_to  = cast('9999-12-31' as datetime) then null
        else cast(snap.dbt_valid_to as date)
    end as valid_to,
    (snap.dbt_valid_to = cast('9999-12-31' as timestamp)) as is_current,
    case
        when datediff('day', cast(snap.dbt_valid_to as date), latest.snapshot_date) > 3
        then 'closed'
        else 'active'
    end as status
from snap_jobs_scd2 snap
cross join latest
