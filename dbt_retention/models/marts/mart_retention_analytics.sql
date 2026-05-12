with subscriptions as (
    select * from {{ ref('stg_subscriptions') }}
),

accounts as (
    select * from {{ ref('stg_accounts') }}
),

usage_summary as (
    select * from {{ ref('int_usage_summary') }}
),

support_summary as (
    select * from {{ ref('int_support_summary') }}
),

churn_summary as (
    select * from {{ ref('int_churn_summary') }}
),

final as (
    select
        s.subscription_id,
        s.account_id,
        s.start_date,
        s.end_date,
        s.plan_tier as plan_tier_subscription,
        s.seats as seats_subscription,
        s.mrr_amount,
        s.arr_amount,
        s.billing_frequency,
        s.auto_renew_flag,

        a.account_name,
        a.industry,
        a.country,
        a.signup_date,
        a.referral_source,
        a.plan_tier as plan_tier_account,
        a.seats as seats_account,
        a.is_trial as is_trial_account,
        a.churn_flag as account_churn_flag,

        date_diff('day', a.signup_date, current_date) as customer_tenure_days,
        date_diff('day', s.start_date, coalesce(s.end_date, current_date)) as subscription_duration_days,
        s.mrr_amount / nullif(s.seats, 0) as mrr_per_seat,

        coalesce(u.total_usage_count, 0) as total_usage_count,
        coalesce(u.total_usage_duration_secs, 0) as total_usage_duration_secs,
        coalesce(u.total_error_count, 0) as total_error_count,
        coalesce(u.usage_days, 0) as usage_days,

        coalesce(t.total_tickets, 0) as total_tickets,
        coalesce(t.avg_resolution_time_hours, 0) as avg_resolution_time_hours,
        t.avg_satisfaction_score,
        coalesce(t.total_escalations, 0) as total_escalations,
        coalesce(t.avg_first_response_minutes, 0) as avg_first_response_minutes,

        coalesce(c.churn_events_count, 0) as churn_events_count,
        coalesce(c.total_refund_amount, 0) as total_refund_amount,
        c.latest_churn_date,
        cast(coalesce(c.reactivation_flag, 0) as boolean) as reactivation_flag,

        case 
            when coalesce(c.churn_events_count, 0) > 0 then true 
            else false 
        end as has_churn_event,

        case 
            when coalesce(t.total_tickets, 0) >= 5 then true 
            else false 
        end as high_ticket_volume_flag,

        case 
            when coalesce(u.total_usage_count, 0) < (
                select median(total_usage_count) from usage_summary
            ) then true
            else false
        end as low_usage_flag,

        case 
            when s.mrr_amount >= (
                select quantile_cont(mrr_amount, 0.75) from subscriptions
            ) then true
            else false
        end as high_revenue_account_flag,

        case 
            when coalesce(c.churn_events_count, 0) > 0 
              or coalesce(u.total_usage_count, 0) < (
                    select median(total_usage_count) from usage_summary
                )
            then s.mrr_amount
            else 0
        end as revenue_at_risk,

        case 
            when s.end_date is null then 'Active'
            else 'Ended'
        end as subscription_status,

        case 
            when coalesce(c.churn_events_count, 0) > 0 then 'Churned'
            else 'Active / No Churn Event'
        end as churn_status

    from subscriptions s
    left join accounts a
        on s.account_id = a.account_id
    left join usage_summary u
        on s.subscription_id = u.subscription_id
    left join support_summary t
        on s.account_id = t.account_id
    left join churn_summary c
        on s.account_id = c.account_id
)

select * from final