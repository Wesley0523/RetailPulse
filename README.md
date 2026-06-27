# RetailPulse

**An end-to-end AWS data engineering platform combining batch and streaming ingestion, orchestration, warehousing, and analytics — built to demonstrate production-grade data engineering fundamentals.**

RetailPulse simulates the data platform for an online retailer: daily order/product exports arrive as batch files, while customer click and cart events stream in continuously. The pipeline ingests, transforms, models, and surfaces both into a single trustworthy warehouse, with infrastructure, deployment, and monitoring handled the way a real production system would.

---

## Architecture

```
Batch source (ERP/CSV)         Streaming source (clickstream)
        │                               │
        ▼                               ▼
   S3 raw zone                  Kinesis Data Streams
        │                               │
        ▼                               ▼
   AWS Glue ETL  ◄── scheduled ──►  Lambda processor
   (PySpark)         by MWAA          (stream transform)
        │                               │
        └──────────────┬────────────────┘
                        ▼
                S3 curated zone
                        │
                        ▼
        Redshift Serverless + dbt models
              (star schema, tested)
                        │
                        ▼
              QuickSight dashboards
```

**Cross-cutting layer:** Terraform (all infra as code) · GitHub Actions (CI/CD, dbt tests on PR) · CloudWatch + SNS (pipeline failure alerting)

---

## Tech Stack

| Layer | Tools |
|---|---|
| Ingestion | Amazon S3, Kinesis Data Streams |
| Processing | AWS Glue (PySpark), AWS Lambda |
| Orchestration | Amazon MWAA (Apache Airflow) |
| Warehouse & modeling | Redshift Serverless, dbt |
| Consumption | Amazon QuickSight |
| Infrastructure as Code | Terraform |
| CI/CD | GitHub Actions |
| Monitoring | CloudWatch, SNS |

---

## Repo Structure

```
retailpulse/
├── infra/                  # Terraform modules (S3, IAM, Redshift, MWAA, networking)
├── ingestion/
│   ├── batch_generator/    # Fake ERP/order data generator
│   └── stream_producer/    # Kinesis clickstream event producer
├── glue_jobs/              # PySpark batch transformation scripts
├── lambda/                 # Stream processing function
├── dbt/
│   ├── models/staging/
│   └── models/marts/       # Star schema: fact_orders, fact_events, dim_customer, dim_product, dim_date
├── airflow_dags/           # MWAA DAG definitions
├── .github/workflows/      # CI/CD pipelines
└── README.md
```

---

## What This Demonstrates

| Layer | Fundamental it proves |
|---|---|
| Sources | Modeling realistic, messy data inputs |
| Ingestion | Batch vs. streaming ingestion patterns |
| Processing | Distributed transform logic, event-driven compute |
| Orchestration | DAG design, scheduling, dependency/failure handling |
| Storage & modeling | Dimensional modeling, transformation testing |
| Consumption | Translating data into business-facing answers |
| Cross-cutting | Infra as code, CI/CD discipline, production monitoring |

---

## Build Plan

1. Terraform for S3 buckets, IAM roles, Redshift Serverless workgroup
2. Batch path: generator → S3 raw → Glue job → S3 curated
3. Streaming path: producer → Kinesis → Lambda → S3 curated
4. dbt project on Redshift: staging models, then star schema with tests
5. MWAA DAG to schedule Glue nightly and trigger dbt afterward
6. GitHub Actions: `terraform plan` on PR, apply + dbt run/test on merge
7. CloudWatch dashboard + SNS alert on pipeline failure; QuickSight dashboard on the marts

---

## Cost Notes

MWAA has no meaningful free tier — environments bill hourly even when idle, and a NAT gateway in the VPC is often the largest hidden cost driver. To keep this a portfolio project and not a surprise bill:

- Set a billing alarm before provisioning anything.
- Consider MWAA Serverless (pay-per-task) over an always-on environment.
- `terraform destroy` the MWAA/Redshift stack between demo recordings rather than leaving it running.

---

## Status

🚧 In progress — built as a portfolio project to demonstrate AWS data engineering fundamentals: batch + streaming ingestion, orchestration, dimensional modeling, infrastructure as code, and production monitoring.