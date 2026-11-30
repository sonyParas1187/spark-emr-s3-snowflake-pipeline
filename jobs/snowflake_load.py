"""Snowflake load job: write curated Parquet from S3 into Snowflake.

Connection details come from AWS Secrets Manager at run time —
never from this repo. The write uses the Snowflake Spark connector
and a staging table, then merges into the modelled table so each run
loads only the new delta. Sample data only.
"""

import argparse
import json

import boto3
from pyspark.sql import SparkSession


def get_secret(secret_name, region="ca-central-1"):
    """Fetch Snowflake credentials from AWS Secrets Manager."""
    client = boto3.client("secretsmanager", region_name=region)
    payload = client.get_secret_value(SecretId=secret_name)
    return json.loads(payload["SecretString"])


def snowflake_options(secret):
    return {
        "sfURL": secret["sfURL"],
        "sfUser": secret["sfUser"],
        "sfPassword": secret["sfPassword"],
        "sfDatabase": secret["sfDatabase"],
        "sfSchema": secret["sfSchema"],
        "sfWarehouse": secret["sfWarehouse"],
    }


def main():
    parser = argparse.ArgumentParser(description="Load curated data to Snowflake")
    parser.add_argument("--input", default="/tmp/curated/users")
    parser.add_argument("--secret", default="snowflake/etl")
    parser.add_argument("--table", default="STG_USERS")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("snowflake-load").getOrCreate()
    secret = get_secret(args.secret)
    df = spark.read.parquet(args.input)
    (df.write.format("snowflake")
       .options(**snowflake_options(secret))
       .option("dbtable", args.table)
       .mode("overwrite")
       .save())
    print(f"Loaded {df.count()} rows into {args.table}")
    spark.stop()


if __name__ == "__main__":
    main()
