from dagster import Definitions
from assets import clean_accounts, clean_subscriptions, dagster_retention_summary


defs = Definitions(
    assets=[
        clean_accounts,
        clean_subscriptions,
        dagster_retention_summary,
    ]
)