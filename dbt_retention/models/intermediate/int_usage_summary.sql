select
    subscription_id,
    sum(usage_count) as total_usage_count,
    sum(usage_duration_secs) as total_usage_duration_secs,
    sum(error_count) as total_error_count,
    count(distinct usage_date) as usage_days
from {{ ref('stg_feature_usage') }}
group by subscription_id