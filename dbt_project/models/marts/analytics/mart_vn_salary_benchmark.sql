with dim_jobs_scd2 as (
    select *
    from {{ ref('dim_jobs_scd2') }}
    where is_current = true and is_salary_disclosed = true
)

select
    role_category,
    seniority_level,
    city_normalized,
    market_segment,
    count(distinct job_fingerprint) as job_count,
    median(salary_min_vnd_monthly) as median_min_vnd,
    median(salary_max_vnd_monthly) as median_max_vnd,
    percentile_cont(0.25) within group (order by salary_max_vnd_monthly) as p25_max_vnd,
    percentile_cont(0.75) within group (order by salary_max_vnd_monthly) as p75_max_vnd,
    median(salary_min_usd_monthly) as median_min_usd,
    median(salary_max_usd_monthly) as median_max_usd
from dim_jobs_scd2
group by role_category, seniority_level, city_normalized, market_segment
