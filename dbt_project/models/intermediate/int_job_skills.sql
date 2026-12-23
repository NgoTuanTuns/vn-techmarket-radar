{{ config(materialized='table') }}

with deduped as (
    select
        job_fingerprint,
        snapshot_date,
        unnest(skills) as skill_name
    from {{ ref('int_jobs_deduped') }}
)

select distinct
    job_fingerprint,
    snapshot_date,
    skill_name
from deduped
where skill_name is not null
