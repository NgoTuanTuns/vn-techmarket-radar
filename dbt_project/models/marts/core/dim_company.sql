select
    md5(company_name_normalized) as company_sk,
    company_name_normalized,
    any_value(company_name_raw) as company_name_display,
    bool_or(is_active_on_ats) as has_direct_ats,
    case
        when bool_or(is_active_on_ats) then 'Enterprise_Direct_ATS'
        when bool_or(market_segment = 'Global_Remote_APAC') then 'Global_Remote'
        else 'VN_JobBoard_Company'
    end as company_segment
from {{ ref('int_jobs_deduped') }}
group by company_name_normalized
