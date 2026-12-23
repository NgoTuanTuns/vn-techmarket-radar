with source as (
    select * from {{source('bronze','remotive')}}
),

cleaned as (
    select
        source_name,
        cast(id as varchar) as source_job_id,
        trim(title) as raw_job_title,
        trim(company_name) as raw_company_name,
        candidate_required_location as raw_locations,
        url as job_url,
        'remote' as raw_work_mode,
        coalesce(trim(salary), '') != '' as is_salary_disclosed,
        cast(null as bigint) as raw_salary_min,
        cast(null as bigint) as raw_salary_max,
        cast(null as varchar) as raw_salary_currency,
        salary as raw_salary_text,
        coalesce(tags, []::varchar[]) as raw_skills,
        description as raw_description,
        cast(null as varchar) as raw_job_level,
        publication_date as posted_at_utc,
        cast(null as timestamptz) as expired_at_utc,
        false as is_reposted,
        0 as refresh_count,
        ingested_at_utc,
        cast(dt as date) as snapshot_date
    from source
)

select
    *
from cleaned
