select
    account_id,
    account_name,
    industry,
    country,
    cast(signup_date as date) as signup_date,
    referral_source,
    plan_tier,
    seats,
    is_trial,
    churn_flag
from read_csv_auto('../data/processed/accounts_clean.csv')