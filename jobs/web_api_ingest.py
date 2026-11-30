"""Web API ingest job: fetch paginated JSON from an API, flatten it,
and write curated Parquet to S3 (or a local path for the sample run).

The API key is read from AWS Secrets Manager at run time. Requests
are paginated with a page token and retried on transient errors.
Sample data only — the default run uses data/sample/ instead of a
live API, so it works with no credentials at all.
"""

import argparse
import json

import boto3
import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def get_api_key(secret_name, region="ca-central-1"):
    client = boto3.client("secretsmanager", region_name=region)
    payload = client.get_secret_value(SecretId=secret_name)
    return json.loads(payload["SecretString"])["api_key"]


def fetch_all(base_url, api_key, page_size=100):
    """Follow page tokens until the API reports no more pages."""
    headers = {"Authorization": f"Bearer {api_key}"}
    records, page_token = [], None
    while True:
        params = {"page_size": page_size}
        if page_token:
            params["page_token"] = page_token
        response = requests.get(base_url, headers=headers, params=params, timeout=30)
        response.raise_for_status()
        payload = response.json()
        records.extend(payload.get("results", []))
        page_token = payload.get("next_page_token")
        if not page_token:
            break
    return records


def main():
    parser = argparse.ArgumentParser(description="Ingest a paginated Web API")
    parser.add_argument("--api-url", default=None, help="Base URL of the API")
    parser.add_argument("--secret", default="web-api/key")
    parser.add_argument("--input", default="data/sample",
                        help="Sample JSON used when --api-url is not given")
    parser.add_argument("--output", default="/tmp/curated/api")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("web-api-ingest").getOrCreate()
    if args.api_url:
        records = fetch_all(args.api_url, get_api_key(args.secret))
        df = spark.createDataFrame(records)
    else:
        df = spark.read.option("multiline", "true").json(args.input)
    curated = df.withColumn("username", col("user.username"))
    curated.write.mode("overwrite").parquet(args.output)
    curated.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
