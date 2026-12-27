{{
    config(
        materialized='incremental',
        unique_key='job_snapshot_id'
    )
}}

with int_jobs_deduped as (
    select * from {{ ref('int_jobs_deduped') }}
    {% if is_incremental() %}
        where snapshot_date >= (select max(snapshot_date) from {{ this }})
    {% endif %}
),

dim_location as (
    select location_sk, city_normalized from {{ref('dim_location')}}
),

dim_date as (
    select date_key, full_date from {{ref('dim_date')}}
),

dim_company as (
    select company_sk, company_name_normalized from {{ref('dim_company')}}
),

dim_jobs_scd2 as (
    select
        job_sk,
        job_fingerprint,
        valid_from,
        valid_to,
        is_current
    from {{ ref('dim_jobs_scd2') }}
),

repost_history as (
    select job_fingerprint,
        snapshot_date,
        sum(
            case
                when datediff('day', prev_date, snapshot_date) > 3
                then 1
                else 0
            end
        ) over(partition by job_fingerprint order by snapshot_date) as repost_count
    from (
        select
            job_fingerprint,
            snapshot_date,
            lag(snapshot_date) over(partition by job_fingerprint order by snapshot_date) as prev_date
        from {{ref('int_jobs_deduped')}}
    )
)


select
    ijd.job_snapshot_id,
    ijd.snapshot_date,
    dd.date_key,
    djs.job_sk,
    dc.company_sk,
    dl.location_sk,
    greatest(date_diff('day', cast(ijd.posted_at_utc as date), ijd.snapshot_date), 0) as days_open_so_far,
    coalesce(rh.repost_count, 0) + case when ijd.is_reposted then 1 else 0 end as repost_count,
    ijd.refresh_count,
    ijd.is_salary_disclosed,
    ijd.is_active_on_job_board as active_on_job_board,
    ijd.is_active_on_ats as active_on_direct_ats
from int_jobs_deduped as ijd
inner join dim_date as dd
    on ijd.snapshot_date = dd.full_date
inner join dim_company as dc
    on ijd.company_name_normalized = dc.company_name_normalized
inner join dim_location as dl
    on ijd.city_normalized = dl.city_normalized
inner join dim_jobs_scd2 as djs
    on ijd.job_fingerprint = djs.job_fingerprint
    and ijd.snapshot_date >= djs.valid_from
    and ijd.snapshot_date < coalesce(djs.valid_to, date '9999-12-31')
left join repost_history as rh
    on ijd.job_fingerprint = rh.job_fingerprint
    and ijd.snapshot_date = rh.snapshot_date
qualify row_number() over (
    partition by ijd.job_snapshot_id
    order by djs.is_current desc, djs.valid_from desc
) = 1
