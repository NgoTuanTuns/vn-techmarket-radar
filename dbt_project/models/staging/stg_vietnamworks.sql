with source as (
    select * from {{source('bronze','vietnamworks')}}
),

cleaned as (
    select
        source_name,
        cast(job_id as varchar) as source_job_id,
        trim(job_title) as raw_job_title,
        trim(company_name) as raw_company_name,
        array_to_string(working_locations, ', ') as raw_locations,
        job_url,
        cast(null as varchar) as raw_work_mode,
        is_salary_visible as is_salary_disclosed,
        case
            when is_salary_visible and salary_min > 0
            then salary_min
            else cast(null as bigint)
        end as raw_salary_min,
        case
            when is_salary_visible and salary_max > 0
            then salary_max
            else cast(null as bigint)
        end as raw_salary_max,
        salary_currency as raw_salary_currency,
        pretty_salary as raw_salary_text,
        skills as raw_skills,
        trim(concat_ws(' ', coalesce(job_description, ''), coalesce(job_requirement, ''))) as raw_description,
        job_level as raw_job_level,
        created_on as posted_at_utc,
        expired_on as expired_at_utc,
        is_reposted,
        coalesce(len(refresh_info), 0) as refresh_count,
        ingested_at_utc,
        cast(dt as date) as snapshot_date
    from source
)

select * from cleaned
