![Tableau Dashboard](screenshots/dashboard_overview.png)

# B2B SaaS Retention Analytics ETL Pipeline

An end-to-end B2B SaaS analytics project focused on customer retention, churn analysis, revenue at risk, subscription behaviour and automated ETL workflow using Python, SQL, Tableau, Apache Airflow and Dagster.

This project analyses multi-table SaaS customer data and demonstrates a complete analytics pipeline from raw data quality checks to feature engineering, SQL analysis, A/B testing, workflow orchestration and business dashboarding.

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Business Problem](#business-problem)
3. [Dataset](#dataset)
4. [Project Structure](#project-structure)
5. [Data Model](#data-model)
6. [ETL Pipeline and Data Cleaning](#etl-pipeline-and-data-cleaning)
7. [Analytics Mart](#analytics-mart)
8. [SQL Analysis](#sql-analysis)
9. [A/B Testing](#ab-testing)
10. [Airflow ETL Pipeline](#airflow-etl-pipeline)
11. [dbt Transformation Layer](#dbt-transformation-layer)
12. [Dagster Asset-Based Prototype](#dagster-asset-based-prototype)
13. [Tableau Dashboard](#tableau-dashboard)
14. [Key Insights](#key-insights)
15. [Business Recommendations](#business-recommendations)
16. [Tools Used](#tools-used)
17. [Project Outcome](#project-outcome)

---

## Project Overview

This project analyses B2B SaaS customer retention data to understand churn behaviour, revenue exposure, subscription performance, product usage patterns and support-related risk signals.

The project uses a multi-table dataset containing account metadata, subscription lifecycle data, feature usage logs, support tickets and churn events.

The final output is a clean retention analytics mart used for SQL analysis, A/B testing and Tableau dashboard reporting.

This project simulates a real analytics workflow where raw operational data is transformed into business-ready reporting data through an ETL pipeline.

---

## Business Problem

B2B SaaS companies need to understand why customers churn, which accounts create the highest revenue risk and where retention teams should focus their efforts.

Raw SaaS data is usually spread across multiple operational tables, including subscriptions, product usage, support activity and churn records. This makes it difficult to analyse customer retention without building a clean analytical layer.

This project answers practical business questions such as:

- Which customer segments have the highest churn risk?
- Which industries generate the highest revenue at risk?
- Which countries have the highest churn rate?
- Which subscription plans represent the largest revenue exposure?
- Do product usage patterns indicate churn risk?
- Does support experience differ between churned and active accounts?
- Can the ETL workflow be automated using Apache Airflow?
- Can Dagster be used to prototype an asset-based data workflow?
- What impact could a proactive retention campaign have on churn?

---

## Dataset

The dataset contains five B2B SaaS source tables:

```text
accounts.csv - customer metadata
subscriptions.csv - subscription lifecycles and revenue
feature_usage.csv - daily product interaction logs
support_tickets.csv - support activity and satisfaction scores
churn_events.csv - churn dates, reasons and refund behaviour
```

Key fields used in this project:

```text
account_id
subscription_id
industry
country
signup_date
plan_tier
seats
start_date
end_date
mrr_amount
arr_amount
billing_frequency
usage_count
usage_duration_secs
error_count
ticket_id
resolution_time_hours
satisfaction_score
escalation_flag
churn_date
reason_code
refund_amount_usd
is_reactivation
```

The dataset includes:

```text
500 accounts
5,000 subscriptions
25,000 feature usage records
2,000 support tickets
600 churn events
```

---

## Project Structure

```text
b2b-saas-retention-analytics-etl-pipeline/
│
├── data/
│   ├── raw/                    # Original source CSV files
│   └── processed/              # Cleaned tables and analytics mart
│
├── notebooks/                  # Jupyter notebooks for EDA, ETL, SQL and A/B testing
│
├── sql/                        # SQL analysis files
│
├── src/                        # Python scripts for reusable ETL logic
│
├── orchestration/
│   ├── airflow/                # Airflow DAG
│   └── dagster/                # Dagster asset workflow prototype
│
├── tableau/                    # Tableau workbook files
│
├── outputs/                    # Exported analysis outputs
│
├── screenshots/                # Project screenshots for README
│
├── README.md
├── requirements.txt
└── docker-compose.yml
```

---

## Data Model

The project uses a multi-table B2B SaaS data model.

Main relationships:

```text
accounts.account_id -> subscriptions.account_id
subscriptions.subscription_id -> feature_usage.subscription_id
accounts.account_id -> support_tickets.account_id
accounts.account_id -> churn_events.account_id
```

The model was recreated in Tableau to show how the source tables connect before building the final analytics layer.

![Tableau Data Model](screenshots/tableau_data_model.png)

---

## ETL Pipeline and Data Cleaning

The ETL process was built using Python and Pandas.

Main ETL steps:

```text
Extract raw CSV files
Clean and standardise source tables
Convert date columns into datetime format
Validate missing values and duplicates
Create feature engineering columns
Aggregate usage and support data
Join multiple source tables
Build final retention analytics mart
Export Tableau-ready dataset
```

Data quality checks included:

- checking table shapes
- checking column types
- detecting missing values
- checking duplicate rows
- validating key columns
- standardising date fields

### Data Type Standardisation

![Data Type Standardisation](screenshots/data_type_standardization.png)

Important cleaning decisions:

- Missing `end_date` values were kept because they represent active subscriptions.
- Missing `satisfaction_score` values were treated as non-rated support tickets.
- Missing `feedback_text` values were kept because not all churned customers leave feedback.
- Date columns were converted from text to datetime format.
- Cleaned tables were exported into the `data/processed/` folder.

---

## Analytics Mart

The main output of the ETL process is:

```text
retention_analytics_mart.csv
```

The analytics mart combines account, subscription, product usage, support ticket and churn event data into one business-ready table.

Created analytical fields included:

```text
customer_tenure_days
subscription_duration_days
mrr_per_seat
total_usage_count
total_usage_duration_secs
total_error_count
usage_days
total_tickets
avg_resolution_time_hours
avg_satisfaction_score
total_escalations
avg_first_response_minutes
churn_events_count
total_refund_amount
reactivation_flag
has_churn_event
high_ticket_volume_flag
low_usage_flag
high_revenue_account_flag
revenue_at_risk
subscription_status
churn_status
```

### Feature Usage Aggregation

![Feature Usage Aggregation](screenshots/feature_usage_aggregation.png)

### Support Ticket Aggregation

![Support Ticket Aggregation](screenshots/support_ticket_aggregation.png)

### Retention Analytics Mart Preview

![Retention Analytics Mart](screenshots/retention_analytics_mart_preview.png)

---

## SQL Analysis

SQL analysis was performed using DuckDB to simulate analytical querying and business reporting logic.

The SQL analysis focused on:

- total accounts and subscriptions
- total MRR and ARR
- revenue at risk
- churn rate
- churn by plan tier
- churn by industry
- revenue at risk by country
- usage behaviour by churn status
- support experience by churn status

Example KPI output:

```text
Total subscriptions: 5,000
Total accounts: 500
Total MRR: $11.34M
Total ARR: $136.06M
Revenue at risk: $9.68M
Average MRR per subscription: $2,267.75
```

### Churn by Plan Tier

![Churn by Plan Tier](screenshots/sql_churn_by_plan_tier.png)

### Churn by Industry

![Churn by Industry](screenshots/sql_churn_by_industry.png)

### Revenue at Risk by Country

![Revenue at Risk by Country](screenshots/sql_revenue_at_risk_by_country.png)

---

## A/B Testing

A simulated A/B test was created to evaluate whether a proactive retention campaign could reduce churn among B2B SaaS customers.

Test setup:

```text
Control group: customers without proactive retention campaign
Treatment group: customers with simulated proactive retention campaign
Metric: churn rate
Additional metric: estimated MRR retained
```

### A/B Test Results

```text
Control churn rate: 71.60%
Treatment churn rate: 69.52%
Difference: 2.08 percentage points
Estimated MRR retained: $119,954.45
t-statistic: 1.6136
p-value: 0.1067
Statistically significant at 5% level: False
```

![A/B Test Results](screenshots/ab_test_results_summary.png)

The treatment group showed a lower churn rate and positive estimated MRR retention. However, the result was not statistically significant at the 5% level, meaning the campaign would need further testing with a longer test period or larger sample size.

This demonstrates that the analysis does not rely only on surface-level differences, but also checks whether the observed difference is statistically meaningful.

---

## Airflow ETL Pipeline

Apache Airflow was used to orchestrate the ETL workflow through a DAG.

The Airflow DAG automates the following process:

```text
extract_raw_csv_data
        ↓
clean_source_tables
        ↓
build_retention_analytics_mart
        ↓
export_tableau_ready_dataset
```

The pipeline performs:

- extracting raw SaaS source tables
- cleaning date fields and source tables
- building the final retention analytics mart
- exporting a Tableau-ready dataset

### Airflow ETL Pipeline Success

![Airflow ETL Pipeline](screenshots/airflow_etl_pipeline_success.png)

This shows that the ETL pipeline was successfully executed in the Airflow UI using Docker.

---

## dbt Transformation Layer

dbt was added as a SQL-based transformation layer to model cleaned B2B SaaS data into staging, intermediate and mart-level tables.

The dbt layer makes the transformation process more modular, testable and closer to a modern analytics engineering workflow. It adds a structured SQL modelling layer between cleaned source data and the final retention analytics mart.

The dbt project includes:

```text
Staging models:
stg_accounts
stg_subscriptions
stg_feature_usage
stg_support_tickets
stg_churn_events

Intermediate models:
int_usage_summary
int_support_summary
int_churn_summary

Mart model:
mart_retention_analytics
```

The final dbt mart recreates the retention analytics layer used for churn analysis, revenue at risk monitoring and Tableau reporting.

### dbt Model Structure

The dbt workflow follows a clear layered structure:

```text
Cleaned source CSV files
        ↓
Staging models
        ↓
Intermediate aggregation models
        ↓
Final mart_retention_analytics model
        ↓
Dashboard and business analysis
```

This structure separates raw source preparation, intermediate business logic and final reporting output.

### dbt Data Quality Testing

dbt tests were added to validate key fields and business logic, including:

- not null checks
- unique key checks
- accepted values checks
- model-level documentation

During testing, dbt identified duplicate `usage_id` values in the feature usage table. The staging model was updated using a `row_number()` deduplication strategy, after which the dbt tests were re-run successfully.

This demonstrates a realistic data quality workflow where issues are detected, fixed and validated through automated tests.

### dbt Duplicate Issue Detected

![dbt Duplicate Issue](screenshots/dbt_test_duplicate_issue.png)

### dbt Test Success

![dbt Test Success](screenshots/dbt_test_success.png)

### dbt Outcome

The dbt extension improved the project by adding:

- SQL-based transformation modelling
- tested staging, intermediate and mart layers
- automated data quality checks
- clearer analytics engineering workflow
- stronger alignment with modern data analyst and analytics engineer requirements

---
## Dagster Asset-Based Prototype

Dagster was added as a lightweight asset-based orchestration prototype.

The purpose was to demonstrate a second modern data orchestration approach without duplicating the full Airflow pipeline.

The Dagster workflow includes:

```text
clean_accounts
clean_subscriptions
dagster_retention_summary
```

This prototype shows how clean data assets and summary outputs can be materialised using Dagster.

### Dagster Assets Success

![Dagster Assets](screenshots/dagster_assets_success.png)

---

## Tableau Dashboard

A final Tableau dashboard was created to summarise the main retention and revenue insights in a business-friendly format.

[View Interactive Tableau Dashboard](https://public.tableau.com/views/B2BSaaSRetentionAnalyticsDashboard/B2BSaaSRetentionAnalyticsDashboard)

The dashboard includes:

- KPI cards
- total accounts
- total MRR
- revenue at risk
- churn rate
- average MRR
- revenue at risk by industry
- churn rate by country
- MRR by plan tier
- revenue at risk by plan tier
- active vs churned subscriptions
- support escalations by churn status
- subscription status by plan tier

### Dashboard Preview

![Tableau Dashboard](screenshots/dashboard_overview.png)

The dashboard workbook is stored in the `tableau/` folder.

---

## Key Insights

Key findings from the analysis:

- The dataset contains 500 accounts and 5,000 subscriptions.
- Overall account churn rate was 70.4%.
- Enterprise accounts generated the highest revenue at risk.
- FinTech, DevTools and Cybersecurity had the highest revenue exposure.
- UK had the highest churn rate, while the US represented the largest revenue at risk.
- Product usage metrics were very similar between churned and active accounts, suggesting that usage intensity alone was not a strong churn driver in this dataset.
- Churned accounts showed slightly higher escalation rates and slower first response times.
- The simulated retention campaign reduced churn from 71.60% to 69.52%, but the result was not statistically significant at the 5% level.

---

## Business Recommendations

Based on the analysis, the following actions are recommended:

- Prioritise Enterprise accounts because they represent the highest revenue at risk.
- Focus retention actions on FinTech, DevTools and Cybersecurity segments due to high revenue exposure.
- Investigate UK accounts because they show the highest churn rate.
- Monitor support escalation rates and first response time as potential early warning indicators.
- Do not rely only on product usage volume as a churn signal, because usage levels were similar between churned and active accounts.
- Run a longer and more controlled retention campaign experiment to validate whether proactive retention actions can significantly reduce churn.
- Use the retention analytics mart as a reporting layer for future churn monitoring and account health dashboards.

---

## Tools Used

- Python
- Pandas
- Jupyter Notebook
- SQL
- DuckDB
- Tableau
- Apache Airflow
- Dagster
- Docker
- GitHub

---

## Project Outcome

This project demonstrates a complete B2B SaaS analytics workflow from raw operational data to business-ready insights.

It shows the ability to:

- work with a multi-table SaaS dataset
- perform data quality checks and data type standardisation
- build an ETL pipeline using Python and Pandas
- create an analytics mart for retention reporting
- perform SQL-based churn and revenue analysis
- apply A/B testing and statistical thinking
- automate workflow execution using Apache Airflow
- prototype asset-based orchestration using Dagster
- build a Tableau dashboard for business communication
- translate analytical results into business recommendations

The project is designed to support a Data Analyst portfolio and demonstrate practical skills relevant to Junior Data Analyst, Data Analyst, BI Analyst, Reporting Analyst and Data Quality Analyst roles.