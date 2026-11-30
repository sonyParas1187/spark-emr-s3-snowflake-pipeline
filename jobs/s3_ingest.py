"""S3 ingest job: read raw JSON from S3 and write curated Parquet.

Nested JSON (structs and arrays) is flattened into typed columns.
Curated output is partitioned by load_date. Sample data only — run
against data/sample/ locally, or an S3 prefix on EMR.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode_outer, to_date


def flatten(df):
    """Flatten one level of nested structs and explode array columns."""
    for field in list(df.schema.fields):
        name = field.name
        dtype = str(field.dataType)
        if dtype.startswith("StructType"):
            for sub in field.dataType.fields:
                df = df.withColumn(f"{name}_{sub.name}", col(name)[sub.name])
            df = df.drop(name)
        elif dtype.startswith("ArrayType"):
            df = df.withColumn(name, explode_outer(col(name)))
    return df


def main():
    parser = argparse.ArgumentParser(description="Ingest raw JSON from S3")
    parser.add_argument("--input", default="data/sample")
    parser.add_argument("--output", default="/tmp/curated/users")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("s3-ingest").getOrCreate()
    raw = spark.read.option("multiline", "true").json(args.input)
    curated = flatten(raw).withColumn("load_date", to_date(col("event_ts")))
    curated.write.mode("overwrite").partitionBy("load_date").parquet(args.output)
    curated.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
