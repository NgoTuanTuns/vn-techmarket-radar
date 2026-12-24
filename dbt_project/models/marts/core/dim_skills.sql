select distinct
    md5(skill_name) as skill_sk,
    skill_name,
    skill_category
from {{ ref('skills_taxonomy') }}
