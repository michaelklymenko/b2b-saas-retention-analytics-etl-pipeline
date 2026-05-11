import pandas as pd
from pathlib import Path
from dagster import asset


PROJECT_PATH = Path(__file__).resolve().parents[2]

RAW_PATH = PROJECT_PATH / "data" / "raw"
PROCESSED_PATH = PROJECT_PATH / "data" / "processed"


@asset
def clean_accounts():
    accounts = pd.read_csv(RAW_PATH / "ravenstack_accounts.csv")
    accounts["signup_date"] = pd.to_datetime(accounts["signup_date"], errors="coerce")

    PROCESSED_PATH.mkdir(parents=True, exist_ok=True)
    accounts.to_csv(PROCESSED_PATH / "accounts_clean_dagster.csv", index=False)

    return accounts


@asset
def clean_subscriptions():
    subscriptions = pd.read_csv(RAW_PATH / "ravenstack_subscriptions.csv")
    subscriptions["start_date"] = pd.to_datetime(subscriptions["start_date"], errors="coerce")
    subscriptions["end_date"] = pd.to_datetime(subscriptions["end_date"], errors="coerce")

    PROCESSED_PATH.mkdir(parents=True, exist_ok=True)
    subscriptions.to_csv(PROCESSED_PATH / "subscriptions_clean_dagster.csv", index=False)

    return subscriptions


@asset
def dagster_retention_summary(clean_accounts, clean_subscriptions):
    retention_summary = clean_subscriptions.merge(
        clean_accounts,
        on="account_id",
        how="left",
        suffixes=("_subscription", "_account")
    )

    summary = (
        retention_summary
        .groupby("plan_tier_subscription")
        .agg(
            subscriptions_count=("subscription_id", "count"),
            accounts_count=("account_id", "nunique"),
            total_mrr=("mrr_amount", "sum"),
            avg_mrr=("mrr_amount", "mean")
        )
        .reset_index()
    )

    summary.to_csv(PROCESSED_PATH / "dagster_retention_summary.csv", index=False)

    return summary