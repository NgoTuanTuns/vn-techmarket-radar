{{ config(materialized='table') }}
with int_jobs_standardized as (
    select * from {{ref('int_jobs_standardized')}}
),

job_flags as(
    select
        job_fingerprint,
        snapshot_date,
        list(distinct source_name) as source_seen,
        count(distinct source_name) as source_count,
        bool_or(source_name in ('vietnamworks', 'saramin', 'remotive')) as is_active_on_job_board,
        bool_or(source_name in ('greenhouse_ats', 'smartrecruiters_ats')) as is_active_on_ats,
        bool_or(is_reposted) as is_reposted,
        max(refresh_count) as refresh_count
    from int_jobs_standardized
    group by job_fingerprint, snapshot_date
),

ranked as (
    select
        *,
	row_number() over(partition by job_fingerprint, snapshot_date order by
	is_salary_disclosed DESC, length(coalesce(job_description, '')) DESC,
	case when (source_name in ('greenhouse_ats', 'smartrecruiters_ats')) then 1 else 0 end desc) as rn
    FROM int_jobs_standardized
),

cleaned as (
    select
        r.job_fingerprint || '-' || cast(jf.snapshot_date as varchar) as job_snapshot_id,
        r.* exclude(rn, is_reposted, refresh_count),
        jf.source_seen,
        jf.source_count,
        jf.is_active_on_job_board,
        jf.is_active_on_ats,
        jf.is_reposted,
        jf.refresh_count
    from ranked as r
    left join job_flags jf
    on r.job_fingerprint = jf.job_fingerprint
    and r.snapshot_date = jf.snapshot_date
    where rn = 1
)

select * from cleaned
