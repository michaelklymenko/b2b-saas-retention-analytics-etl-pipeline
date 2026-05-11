from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
from pathlib import Path


PROJECT_PATH = Path("/opt/airflow/project")

RAW_PATH = PROJECT_PATH / "data" / "raw"
PROCESSED_PATH = PROJECT_PATH / "data" / "processed"
OUTPUTS_PATH = PROJECT_PATH / "outputs"


def extract_data():
    accounts = pd.read_csv(RAW_PATH / "ravenstack_accounts.csv")
    subscriptions = pd.read_csv(RAW_PATH / "ravenstack_subscriptions.csv")
    feature_usage = pd.read_csv(RAW_PATH / "ravenstack_feature_usage.csv")
    support_tickets = pd.read_csv(RAW_PATH / "ravenstack_support_tickets.csv")
    churn_events = pd.read_csv(RAW_PATH / "ravenstack_churn_events.csv")

    print("Raw data extracted successfully")
    print(f"accounts: {accounts.shape}")
    print(f"subscriptions: {subscriptions.shape}")
    print(f"feature_usage: {feature_usage.shape}")
    print(f"support_tickets: {support_tickets.shape}")
    print(f"churn_events: {churn_events.shape}")


def clean_data():
    PROCESSED_PATH.mkdir(parents=True, exist_ok=True)

    accounts = pd.read_csv(RAW_PATH / "ravenstack_accounts.csv")
    subscriptions = pd.read_csv(RAW_PATH / "ravenstack_subscriptions.csv")
    feature_usage = pd.read_csv(RAW_PATH / "ravenstack_feature_usage.csv")
    support_tickets = pd.read_csv(RAW_PATH / "ravenstack_support_tickets.csv")
    churn_events = pd.read_csv(RAW_PATH / "ravenstack_churn_events.csv")

    accounts["signup_date"] = pd.to_datetime(accounts["signup_date"], errors="coerce")
    subscriptions["start_date"] = pd.to_datetime(subscriptions["start_date"], errors="coerce")
    subscriptions["end_date"] = pd.to_datetime(subscriptions["end_date"], errors="coerce")
    feature_usage["usage_date"] = pd.to_datetime(feature_usage["usage_date"], errors="coerce")
    support_tickets["submitted_at"] = pd.to_datetime(support_tickets["submitted_at"], errors="coerce")
    support_tickets["closed_at"] = pd.to_datetime(support_tickets["closed_at"], errors="coerce")
    churn_events["churn_date"] = pd.to_datetime(churn_events["churn_date"], errors="coerce")

    accounts.to_csv(PROCESSED_PATH / "accounts_clean.csv", index=False)
    subscriptions.to_csv(PROCESSED_PATH / "subscriptions_clean.csv", index=False)
    feature_usage.to_csv(PROCESSED_PATH / "feature_usage_clean.csv", index=False)
    support_tickets.to_csv(PROCESSED_PATH / "support_tickets_clean.csv", index=False)
    churn_events.to_csv(PROCESSED_PATH / "churn_events_clean.csv", index=False)

    print("Clean data exported successfully")


def build_retention_mart():
    accounts = pd.read_csv(PROCESSED_PATH / "accounts_clean.csv")
    subscriptions = pd.read_csv(PROCESSED_PATH / "subscriptions_clean.csv")
    feature_usage = pd.read_csv(PROCESSED_PATH / "feature_usage_clean.csv")
    support_tickets = pd.read_csv(PROCESSED_PATH / "support_tickets_clean.csv")
    churn_events = pd.read_csv(PROCESSED_PATH / "churn_events_clean.csv")

    accounts["signup_date"] = pd.to_datetime(accounts["signup_date"], errors="coerce")
    subscriptions["start_date"] = pd.to_datetime(subscriptions["start_date"], errors="coerce")
    subscriptions["end_date"] = pd.to_datetime(subscriptions["end_date"], errors="coerce")
    feature_usage["usage_date"] = pd.to_datetime(feature_usage["usage_date"], errors="coerce")
    churn_events["churn_date"] = pd.to_datetime(churn_events["churn_date"], errors="coerce")

    accounts["customer_tenure_days"] = (
        pd.Timestamp.today() - accounts["signup_date"]
    ).dt.days

    subscriptions["subscription_duration_days"] = (
        subscriptions["end_date"].fillna(pd.Timestamp.today()) 
        - subscriptions["start_date"]
    ).dt.days

    subscriptions["mrr_per_seat"] = subscriptions["mrr_amount"] / subscriptions["seats"]

    usage_summary = (
        feature_usage
        .groupby("subscription_id")
        .agg(
            total_usage_count=("usage_count", "sum"),
            total_usage_duration_secs=("usage_duration_secs", "sum"),
            total_error_count=("error_count", "sum"),
            usage_days=("usage_date", "nunique")
        )
        .reset_index()
    )

    ticket_summary = (
        support_tickets
        .groupby("account_id")
        .agg(
            total_tickets=("ticket_id", "count"),
            avg_resolution_time_hours=("resolution_time_hours", "mean"),
            avg_satisfaction_score=("satisfaction_score", "mean"),
            total_escalations=("escalation_flag", "sum"),
            avg_first_response_minutes=("first_response_time_minutes", "mean")
        )
        .reset_index()
    )

    churn_summary = (
        churn_events
        .groupby("account_id")
        .agg(
            churn_events_count=("churn_event_id", "count"),
            total_refund_amount=("refund_amount_usd", "sum"),
            latest_churn_date=("churn_date", "max"),
            reactivation_flag=("is_reactivation", "max")
        )
        .reset_index()
    )

    retention_mart = subscriptions.merge(
        accounts,
        on="account_id",
        how="left",
        suffixes=("_subscription", "_account")
    )

    retention_mart = retention_mart.merge(usage_summary, on="subscription_id", how="left")
    retention_mart = retention_mart.merge(ticket_summary, on="account_id", how="left")
    retention_mart = retention_mart.merge(churn_summary, on="account_id", how="left")

    retention_mart["total_usage_count"] = retention_mart["total_usage_count"].fillna(0)
    retention_mart["total_usage_duration_secs"] = retention_mart["total_usage_duration_secs"].fillna(0)
    retention_mart["total_error_count"] = retention_mart["total_error_count"].fillna(0)
    retention_mart["usage_days"] = retention_mart["usage_days"].fillna(0)

    retention_mart["total_tickets"] = retention_mart["total_tickets"].fillna(0)
    retention_mart["avg_resolution_time_hours"] = retention_mart["avg_resolution_time_hours"].fillna(0)
    retention_mart["avg_satisfaction_score"] = retention_mart["avg_satisfaction_score"].fillna(
        retention_mart["avg_satisfaction_score"].median()
    )
    retention_mart["total_escalations"] = retention_mart["total_escalations"].fillna(0)
    retention_mart["avg_first_response_minutes"] = retention_mart["avg_first_response_minutes"].fillna(0)

    retention_mart["churn_events_count"] = retention_mart["churn_events_count"].fillna(0)
    retention_mart["total_refund_amount"] = retention_mart["total_refund_amount"].fillna(0)
    retention_mart["reactivation_flag"] = retention_mart["reactivation_flag"].fillna(False).astype(bool)

    retention_mart["has_churn_event"] = retention_mart["churn_events_count"] > 0
    retention_mart["high_ticket_volume_flag"] = retention_mart["total_tickets"] >= 5
    retention_mart["low_usage_flag"] = retention_mart["total_usage_count"] < retention_mart["total_usage_count"].median()
    retention_mart["high_revenue_account_flag"] = retention_mart["mrr_amount"] >= retention_mart["mrr_amount"].quantile(0.75)

    retention_mart["revenue_at_risk"] = retention_mart.apply(
        lambda row: row["mrr_amount"] if row["has_churn_event"] or row["low_usage_flag"] else 0,
        axis=1
    )

    retention_mart["subscription_status"] = retention_mart["end_date"].apply(
        lambda x: "Active" if pd.isna(x) else "Ended"
    )

    retention_mart["churn_status"] = retention_mart["has_churn_event"].apply(
        lambda x: "Churned" if x else "Active / No Churn Event"
    )

    retention_mart.to_csv(PROCESSED_PATH / "retention_analytics_mart.csv", index=False)

    print("Retention analytics mart built successfully")
    print(retention_mart.shape)


def export_tableau_data():
    OUTPUTS_PATH.mkdir(parents=True, exist_ok=True)

    retention_mart = pd.read_csv(PROCESSED_PATH / "retention_analytics_mart.csv")

    retention_mart.to_csv(
        OUTPUTS_PATH / "tableau_retention_dashboard_data.csv",
        index=False
    )

    print("Tableau-ready dataset exported successfully")
    print(retention_mart.shape)


with DAG(
    dag_id="b2b_saas_retention_etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["b2b-saas", "retention", "etl", "analytics"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_raw_csv_data",
        python_callable=extract_data
    )

    clean_task = PythonOperator(
        task_id="clean_source_tables",
        python_callable=clean_data
    )

    build_mart_task = PythonOperator(
        task_id="build_retention_analytics_mart",
        python_callable=build_retention_mart
    )

    export_task = PythonOperator(
        task_id="export_tableau_ready_dataset",
        python_callable=export_tableau_data
    )

    extract_task >> clean_task >> build_mart_task >> export_task