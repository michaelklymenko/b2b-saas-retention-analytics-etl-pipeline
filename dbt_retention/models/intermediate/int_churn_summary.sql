select
    account_id,
    count(churn_event_id) as churn_events_count,
    sum(refund_amount_usd) as total_refund_amount,
    max(churn_date) as latest_churn_date,
    max(cast(is_reactivation as integer)) as reactivation_flag
from {{ ref('stg_churn_events') }}
group by account_id