# yfinance ELT Pipeline

A serverless ELT pipeline that ingests daily OHLCV stock data and moves it through S3, AWS Glue, Snowflake, and dbt into a Streamlit dashboard.

**Stack:**

![AWS Lambda](https://img.shields.io/badge/AWS_Lambda-FF9900?style=for-the-badge&logo=awslambda&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon_S3-569A31?style=for-the-badge&logo=amazons3&logoColor=white)
![AWS Glue](https://img.shields.io/badge/AWS_Glue-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)

---

## Scope

The pipeline tracks 5 tickers — **AAPL, MSFT, GOOGL, AMZN, NVDA**.

This is a deliberate constraint, not a limitation of the design. The pipeline runs entirely on free-tier and trial-tier services (AWS free tier, Snowflake trial, Streamlit Community Cloud), and every component — Lambda memory, Glue DPU-hours, Snowflake warehouse credits — is billed by compute/data volume. Keeping the ticker universe small keeps the pipeline runnable end-to-end at zero/near-zero cost while still exercising every architectural layer at production scale patterns.

The architecture scales horizontally with no structural changes: adding tickers means extending the `TICKERS` list in the Lambda handler and, optionally, increasing Glue worker allocation for larger transform volume. Beyond ~20-30 tickers, the additional data volume would support more meaningful cross-sectional analysis (sector-level aggregation, market-cap-weighted indices, broader correlation analysis) than the current ticker set and data source can support — the mart layer intentionally excludes sector/company-metadata analysis because that information isn't present in the source data.

---

## Architecture

```mermaid
flowchart TD
    A[EventBridge — cron, weekdays] --> B[Lambda: yfinance extract]
    B -->|Parquet, one file per ticker/day| C[(S3 raw/stocks/)]
    B -->|run manifest, audit trail| C2[(S3 raw/manifests/)]
    C --> D[Glue Crawler — incremental]
    D --> E[Glue Data Catalog: yfinance_raw]
    E --> F[Glue ETL Job — PySpark]
    F -->|clean, cast, dedupe, daily_return, volume_usd| G[(S3 processed/stocks/)]
    G --> H[Glue Data Catalog: yfinance_processed]
    G --> I[Snowflake External Stage]
    I -->|Snowflake Task, scheduled COPY INTO| J[(Snowflake RAW.stocks_raw)]
    J --> K[dbt staging]
    K --> L[dbt intermediate — moving averages, volatility]
    L --> M[dbt marts — fct_daily_stock_performance, dim_company]
    M --> N[Streamlit in Snowflake]
```

Raw data is immutable and never modified after landing. Engineering-grade cleaning (type casting, dedup, null handling) happens in the Glue PySpark job. Business-logic transformation (moving averages, volatility, joins) happens in dbt. The Streamlit layer reads only from dbt marts — never staging or raw.

---

## Tech stack

| Layer | Technology | Notes |
|---|---|---|
| Ingestion | AWS Lambda (Python 3.12, container image via ECR) | Idempotent backfill/daily routing via S3 completion marker |
| Scheduling | AWS EventBridge | Cron, weekdays only |
| Storage | S3 | Single bucket, `raw/` and `processed/` prefixes |
| Cataloging | AWS Glue Crawler | Incremental mode, partition indexing |
| Transformation (engineering) | AWS Glue ETL (PySpark) | Type casting, dedup, window functions, output compaction |
| Warehouse | Snowflake | Storage Integration (IAM role, no static keys) for S3 access |
| Loading | Snowflake Task + scheduled COPY INTO | |
| Transformation (business logic) | dbt-core + dbt-snowflake | staging → intermediate → marts, tested, documented |
| BI | Streamlit in Snowflake | Native Snowpark session |
| IaC / config | Manual console + version-controlled SQL/Python | No CloudFormation/Terraform in current scope |

---

## Data model

**Raw layer** (`raw/stocks/date=YYYY-MM-DD/ticker=TICKER/`): one Parquet file per ticker per trading day, matching each Lambda invocation exactly. Partitioned by ingestion event, not queried directly by anything downstream of Glue.

**Processed layer** (`processed/stocks/year=YYYY/month=MM/ticker=TICKER/`): cleaned, deduplicated, coarser-partitioned Parquet with derived columns `daily_return` and `trading_volume_usd`. Coarser partitioning than raw addresses the small-file problem inherent to daily single-row ingestion.

**Snowflake `RAW.stocks_raw`**: mirror of the processed layer, loaded via `COPY INTO` on a schedule. No transformation applied at this layer.

**dbt models**:
- `staging.stg_stocks` — renamed/typed passthrough of the source, isolates all downstream models from raw schema changes
- `intermediate.int_stock_metrics` — 20-day and 50-day moving averages, 20-day rolling volatility (window functions, partitioned by ticker)
- `marts.dim_company` — ticker-to-display-name mapping
- `marts.fct_daily_stock_performance` — one row per ticker per trading day, joined with `dim_company`, the table Streamlit queries directly

`rpt_sector_summary` and `int_sector_performance` (originally scoped in the architecture) were dropped from this iteration — the pipeline has no source of sector/company metadata, so sector-level aggregation isn't currently supportable without adding a new ingestion source.

---

## IAM / security model

Each AWS service has its own least-privilege role, scoped to specific S3 prefixes and specific actions:

- `yfinance-lambda-role` — `PutObject`/`GetObject` on `raw/stocks/*` and `raw/manifests/*` only
- `yfinance-glue-role` — read on `raw/stocks/*`, write on `processed/*`, `iam:PassRole` scoped to itself for Glue interactive sessions
- `yfinance-snowflake-s3-access-role` — cross-account trust (Snowflake's AWS account), gated by `ExternalId`, read-only on `processed/stocks/*`

No AWS access keys are embedded in code or Docker images. Local development credentials are separated from service execution roles.

---

## Idempotency

Backfill state is tracked with an explicit completion marker (`raw/manifests/backfill_complete.json`), written only after every ticker succeeds in a run — not inferred from data presence, which would treat a partially-failed backfill as complete. A single Lambda handler routes between full backfill and daily-append logic based on this marker's existence.

---

## Repository structure

```
yfinance-elt/
├── lambda/
│   ├── extract/
│   |  └── handler.py           # Lambda entry point — backfill/daily routing
|   ├── routing/
│   |   ├── fetcher.py          # yfinance extraction logic
│   |   └── s3_writer.py        # Parquet writes, completion marker, run manifests
|   └── manifests/
│       ├── Dockerfile
│       └── requirements.txt
├── glue/
│   └── jobs/
│       └── transform_stocks.py # PySpark ETL job
├── snowflake/
│   └── initialize.sql          # Storage integration, stage, raw table, task DDL
|   └── yfinance_streamlit.py   # Streamlit App
|
├── yfinance_dbt/
│   └── models/
│       ├── staging/
│       ├── intermediate/
│       └── marts/
└── README.md
```

---

## Known limitations

- CloudWatch alarms on Lambda/Glue failures are not yet configured; failures currently surface via `dbt test` or manual inspection.
- `dim_company` is a static ticker-to-name mapping, not sourced from an authoritative company reference dataset.
- Cross-region setup: Snowflake account is provisioned in `us-west-2`; the S3 bucket is in `eu-central-1`. Functional, with a small, accepted data-transfer cost at current data volume.

---

## Local development

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r lambda/requirements.txt --break-system-packages
cp .env.example .env   # fill in AWS + Snowflake credentials
```

Run `dbt docs generate` inside `yfinance_dbt/` for an interactive lineage graph of the staging → intermediate → marts model chain.