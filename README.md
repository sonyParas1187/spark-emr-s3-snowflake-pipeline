# spark-emr-s3-snowflake-pipeline

Flagship PySpark ETL pipeline that recreates the shape of a production data platform — without any employer code or real data. All datasets in this repo are small, fictional sample files under `data/sample/`.

## What it does

Four modular jobs move data from raw sources into a modelled, analytics-ready layer:

| Job | Source | Target |
| --- | --- | --- |
| `jobs/s3_ingest.py` | Raw files in Amazon S3 | Curated Parquet in S3 |
| `jobs/snowflake_load.py` | Curated Parquet in S3 | Snowflake staging / modelled tables |
| `jobs/web_api_ingest.py` | A paginated Web API (sample JSON) | Curated Parquet in S3 |
| `jobs/master_job.py` | Curated datasets from all three jobs | One unified master dataset |

The master job joins the datasets with a **LEFT JOIN on `username`**, so every user from the primary dataset is kept even when a matching record does not exist in a secondary source.

## Key patterns

- **Nested JSON flattening** — nested structs and arrays from S3 and API payloads are flattened into typed columns before modelling.
- **Secrets Manager** — Snowflake credentials and API keys are read from AWS Secrets Manager at run time. No secrets are stored in this repo.
- **Partitioning** — curated data is written partitioned by date (`event_date` / `load_date`) so downstream queries scan only what they need.
- **Broadcast joins** — small dimension datasets are broadcast to the executors instead of shuffled, keeping the master join fast and cheap.
- **Change data capture (CDC), slowly changing dimensions (SCD) and delta loads** — the load patterns used in the companion repo [airflow-pipeline-templates](https://github.com/sonyParas1187/airflow-pipeline-templates) apply here too: only changed rows move, history is preserved, and each run processes the new delta.

## Project layout

```text
spark-emr-s3-snowflake-pipeline/
├── README.md
├── jobs/
│   ├── s3_ingest.py          # S3 ingest + nested JSON flattening
│   ├── snowflake_load.py     # S3 -> Snowflake load
│   ├── web_api_ingest.py     # Web API ingest
│   └── master_job.py         # LEFT JOIN on username -> master dataset
├── data/
│   └── sample/               # Fictional sample data only
└── requirements.txt
```

## Running it (locally, with sample data)

```bash
pip install -r requirements.txt
spark-submit jobs/s3_ingest.py --input data/sample --output /tmp/curated
spark-submit jobs/master_job.py --output /tmp/master
```

On AWS, the same jobs run on EMR; the Snowflake load reads its connection details from Secrets Manager.

## Sample data

Every file under `data/sample/` is fictional and invented for this portfolio. Names, usernames and values are placeholders — no real customer, employee or employer data is used anywhere in this repo.

## Author

Sony Paras — Senior Data Engineer, Canada (remote). See the [profile README](https://github.com/sonyParas1187/sonyParas1187) and the other portfolio projects: [kafka-kinesis-streaming-spark](https://github.com/sonyParas1187/kafka-kinesis-streaming-spark) and [airflow-pipeline-templates](https://github.com/sonyParas1187/airflow-pipeline-templates).
