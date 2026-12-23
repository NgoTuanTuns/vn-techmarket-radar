with source as (
    select * from {{source('bronze', 'saramin')}}
),

cleaned as (
    select
        source_name,
        cast(id as varchar) as source_job_id,
        trim(title) as raw_job_title,
        company_display_name as raw_company_name,
        array_to_string(address_region, ', ') as raw_locations,
        detail_url as job_url,
        job_type as raw_work_mode,
        (not salary_is_negotiable and (coalesce(salary_min_filter, 0) > 0 or coalesce(salary_max_filter, 0) > 0)) as is_salary_disclosed,
        case
            when not salary_is_negotiable and salary_min_filter > 0 and salary_min_filter > 0
            then cast(salary_min_filter as bigint)
            else cast(null as bigint)
        end as raw_salary_min,
        case
            when not salary_is_negotiable and salary_max_filter > 0
            then cast(salary_max_filter as bigint)
            else cast(null as bigint)
        end as raw_salary_max,
        salary_currency as raw_salary_currency,
        cast(null as varchar) as raw_salary_text,
        skills as raw_skills,
        trim(concat_ws(' ', coalesce(responsibilities_original, ''), coalesce(requirements_original, ''))) as raw_description,
        array_to_string(job_levels, ', ') as raw_job_level,
        published_datetime as posted_at_utc,
        expires_datetime as expired_at_utc,
        refreshed_datetime > published_datetime as is_reposted,
        case
            when refreshed_datetime > published_datetime is not null
            then 1
            else 0
        end refresh_count,
        ingested_at_utc,
        cast(dt as date) as snapshot_date
    from
        source
)

select * from cleaned
