select distinct
    job_fingerprint,
    md5(skill_name) as skill_sk
from {{ ref('int_job_skills') }}
