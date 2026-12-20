with source as (
    select * from {{source('bronze', 'smartrecruiters_ats')}}
),

cleaned as (
    select
        source_name,
        cast(id as varchar) as source_job_id,
        trim(title) as raw_job_title,
        company_name as raw_company_name,
        coalesce(region, city) as raw_locations,
        'https://jobs.smartrecruiters.com/' || company_identifier || '/' || id as job_url,
        case when isremote then 'Remote' when ishybrid then 'Hybrid' else 'Onsite' end as raw_work_mode,
        false as is_salary_disclosed,
        cast(null as bigint) as raw_salary_min,
        cast(null as bigint) as raw_salary_max,
        cast(null as varchar) as raw_salary_currency,
        cast(null as varchar) as raw_salary_text,
        []::varchar[] as raw_skills,
        cast(null as varchar) as raw_description,
        experience_level as raw_job_level,
        released_date as posted_at_utc,
        cast(null as timestamptz) as expired_at_utc,
        false as is_reposted,
        0 as refresh_count,
        ingested_at_utc,
        cast(dt as date) as snapshot_date
    from
        source
)

select * from cleaned
