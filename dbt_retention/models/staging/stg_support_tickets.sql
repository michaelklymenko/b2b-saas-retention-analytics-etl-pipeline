select
    ticket_id,
    account_id,
    cast(submitted_at as timestamp) as submitted_at,
    cast(closed_at as timestamp) as closed_at,
    resolution_time_hours,
    priority,
    first_response_time_minutes,
    satisfaction_score,
    escalation_flag
from read_csv_auto('../data/processed/support_tickets_clean.csv')