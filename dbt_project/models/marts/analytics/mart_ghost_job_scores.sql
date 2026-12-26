with latest_date as (
    select max(snapshot_date) as max_date
    from {{ ref('fct_job_daily_snapshot') }}
),

ats_last_seen as (
    select
        job_fingerprint,
        max(snapshot_date) as last_seen_on_ats_date
    from {{ ref('int_jobs_deduped') }}
    where is_active_on_ats = true
    group by job_fingerprint
),

latest_job_fact as (
    select
        djs.job_fingerprint,
        djs.title_raw,
        djs.title_normalized,
        djs.company_name_normalized,
        djs.city_normalized,
        djs.role_category,
        djs.seniority_level,
        djs.market_segment,
        djs.status,
        dc.has_direct_ats,
        dc.company_segment,
        fjds.snapshot_date,
        fjds.days_open_so_far,
        fjds.repost_count,
        fjds.refresh_count,
        fjds.is_salary_disclosed,
        fjds.active_on_job_board,
        fjds.active_on_direct_ats,
        coalesce(ijd.source_count, 1) as source_count
    from {{ ref('fct_job_daily_snapshot') }} as fjds
    inner join {{ ref('dim_jobs_scd2') }} as djs
        on fjds.job_sk = djs.job_sk
    inner join {{ ref('dim_company') }} as dc
        on fjds.company_sk = dc.company_sk
    left join {{ ref('int_jobs_deduped') }} as ijd
        on fjds.job_snapshot_id = ijd.job_snapshot_id
    qualify row_number() over (
        partition by djs.job_fingerprint
        order by fjds.snapshot_date desc
    ) = 1
),

ghost_job_scores as (
    select
        ljf.*,
        als.last_seen_on_ats_date,
        ld.max_date as latest_snapshot_date,
        case
            when ljf.days_open_so_far > 60 then 40
            when ljf.days_open_so_far > 45 then 25
            else 0 end +
        case
            when ljf.repost_count >= 3 then 30
            when ljf.repost_count >= 2 then 20
        else 0 end +
        case when not ljf.is_salary_disclosed
            then 10 else 0 end +
        case when days_open_so_far > 30 and refresh_count = 0
            then 10 else 0 end +
        case when source_count >= 2 and days_open_so_far > 45
            then 10 else 0 end as ghost_risk_score
    from latest_job_fact as ljf
    cross join latest_date as ld
    left join ats_last_seen as als
        on ljf.job_fingerprint = als.job_fingerprint
)

select
    *,
    case
        when active_on_direct_ats = false and active_on_job_board = true
            and datediff('day', last_seen_on_ats_date, max_date) > 7
        then 'Confirmed Zombie Job'
        when active_on_direct_ats = true and days_open_so_far > 60 or title_normalized like '%talent pool%'
            or title_normalized like '%multiple openings%' then 'Evergreen / Talent Pool'
        when ghost_risk_score >= 60 then 'Suspected Ghost Job'
        else 'Active Hiring'
    end as job_truth_label
from ghost_job_scores
cross join latest_date
