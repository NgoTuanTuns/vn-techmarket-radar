with skills as (
    select
        bjd.job_fingerprint,
        bjd.skill_sk,
        ds.skill_name,
        ds.skill_category,
        djs.city_normalized,
        djs.role_category
    from {{ref('bridge_job_skill')}} bjd
    inner join {{ref('dim_skills')}} ds
    on bjd.skill_sk = ds.skill_sk
    inner join {{ref('dim_jobs_scd2')}} djs
    on bjd.job_fingerprint = djs.job_fingerprint
    where is_current = true and status = 'active'
)

select
    city_normalized,
    role_category,
    skill_name,
    skill_category,
    count(distinct job_fingerprint) as job_count,
    dense_rank() over (partition by city_normalized order by count(distinct job_fingerprint) desc) as city_skill_rank
from skills
group by city_normalized, role_category, skill_name, skill_category
