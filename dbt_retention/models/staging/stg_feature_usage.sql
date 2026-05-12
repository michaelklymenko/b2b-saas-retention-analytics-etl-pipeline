with source as (
    select
        usage_id,
        subscription_id,
        cast(usage_date as date) as usage_date,
        feature_name,
        usage_count,
        usage_duration_secs,
        error_count,
        is_beta_feature,
        row_number() over (
            partition by usage_id
            order by usage_date desc
        ) as row_num
    from read_csv_auto('../data/processed/feature_usage_clean.csv')
)

select
    usage_id,
    subscription_id,
    usage_date,
    feature_name,
    usage_count,
    usage_duration_secs,
    error_count,
    is_beta_feature
from source
where row_num = 1