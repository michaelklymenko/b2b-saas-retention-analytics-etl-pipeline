select
    churn_event_id,
    account_id,
    cast(churn_date as date) as churn_date,
    reason_code,
    refund_amount_usd,
    preceding_upgrade_flag,
    preceding_downgrade_flag,
    is_reactivation,
    feedback_text
from read_csv_auto('../data/processed/churn_events_clean.csv')