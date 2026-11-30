"""Master job: build one unified dataset from the curated sources.

Reads the curated outputs of s3_ingest.py, snowflake_load.py and
web_api_ingest.py, then joins them with a LEFT JOIN on `username` so
every user in the primary dataset is kept, even without a match in a
secondary source. Small dimension datasets are broadcast.

Sample data only — run against data/sample/ locally, or against
curated S3 paths on EMR. No real or employer data is used.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col


def read(spark, path):
    return spark.read.parquet(path)


def build_master(users, profiles, activity):
    """LEFT JOIN on username; broadcast the small dimension tables."""
    master = (
        users.join(broadcast(profiles), on="username", how="left")
             .join(broadcast(activity), on="username", how="left")
    )
    return master


def sample_data(spark):
    """Tiny fictional sample so the job runs without any cloud resources."""
    users = spark.createDataFrame(
        [("sonya", "Sony A", "Canada"),
         ("alexr", "Alex R", "Canada"),
         ("priyak", "Priya K", "Canada")],
        ["username", "full_name", "country"],
    )
    profiles = spark.createDataFrame(
        [("sonya", "data-engineer"), ("alexr", "analyst")],
        ["username", "role"],
    )
    activity = spark.createDataFrame(
        [("sonya", 12), ("priyak", 4)],
        ["username", "events_last_7d"],
    )
    return users, profiles, activity


def main():
    parser = argparse.ArgumentParser(description="Build the master dataset")
    parser.add_argument("--users", default=None)
    parser.add_argument("--profiles", default=None)
    parser.add_argument("--activity", default=None)
    parser.add_argument("--output", default="/tmp/master")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("master-job").getOrCreate()
    if args.users and args.profiles and args.activity:
        users = read(spark, args.users)
        profiles = read(spark, args.profiles)
        activity = read(spark, args.activity)
    else:
        users, profiles, activity = sample_data(spark)

    master = build_master(users, profiles, activity)
    # Partition by load date so downstream queries scan only what they need.
    master.write.mode("overwrite").partitionBy("country").parquet(args.output)
    master.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
