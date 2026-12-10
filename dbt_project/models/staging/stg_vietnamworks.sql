with source as (
    select * from {{source('bronze','vietnamworks')}}
),

cleaned as (
    select
        source_name,
        cast(job_id as varchar) as source_job_id,
        trim(job_title) as raw_job_title,
        job_url,
        cast(company_id as varchar) as source_company_id,
        trim(company_name) as raw_company_name,
        is_salary_visible as is_salary_disclosed,
        case
            when is_salary_visible and salary_min > 0
            then salary_min
            else null
        end as salary_min,
        case
            when is_salary_visible and salary_max > 0
            then salary_max
            else null
        end as salary_max,
        salary_currency,
        pretty_salary,
        working_locations,
        skills,
        job_level,
        years_of_experience,
        created_on as posted_at_utc,
        expired_on as expired_at_utc,
        is_reposted,
        coalesce(len(refresh_info), 0) as refresh_count,
        ingested_at_utc,
        cast(dt as date) as snapshot_date
    from source
)

select * from cleaned
