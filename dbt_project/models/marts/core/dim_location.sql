select
    md5(city_normalized) as location_sk,
    city_normalized,
    case
        when city_normalized = 'Remote_Global' then 'Global'
        else 'Vietnam'
    end as country,
    case
        when city_normalized = 'Ho Chi Minh' then 'South'
        when city_normalized = 'Hanoi' then 'North'
        when city_normalized = 'Da Nang' then 'Central'
        when city_normalized = 'Remote_Global' then 'APAC_Worldwide'
        else 'Other_VN'
    end as region
from {{ ref('int_jobs_deduped') }}
group by city_normalized
