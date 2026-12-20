with source as (
    select * from {{source('bronze', 'greenhouse_ats')}}
),

cleaned as (
    select
        source_name,
        cast(id as varchar) as source_job_id,
        trim(title) as raw_job_title,
        company_name as raw_company_name,
        location as raw_locations,
        absolute_url as job_url,
        cast(null as varchar) as raw_work_mode,
        false as is_salary_disclosed,
        cast(null as bigint) as raw_salary_min,
        cast(null as bigint) as raw_salary_max,
        cast(null as varchar) as raw_salary_currency,
        cast(null as varchar) as raw_salary_text,
        []::varchar[] as raw_skills,
        trim(concat_ws(' ', coalesce(array_to_string(metadata, ', '), ''), coalesce(content, ''))) as raw_description,
        cast(null as varchar) as raw_job_level,
        first_published as posted_at_utc,
        application_deadline as expired_at_utc,
        false as is_reposted,
        case
            when updated_at > first_published
            then 1
            else 0
        end refresh_count,
        ingested_at_utc,
        cast(dt as date) as snapshot_date
    from
        source
)

select * from cleaned
