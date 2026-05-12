select
    account_id,
    count(ticket_id) as total_tickets,
    avg(resolution_time_hours) as avg_resolution_time_hours,
    avg(satisfaction_score) as avg_satisfaction_score,
    sum(cast(escalation_flag as integer)) as total_escalations,
    avg(first_response_time_minutes) as avg_first_response_minutes
from {{ ref('stg_support_tickets') }}
group by account_id