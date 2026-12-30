import argparse

from bronze import ingest_sales
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)

    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    print("Starting Bronze ingestion...")
    print(f"Source: {args.source}")
    print(f"Target: {args.target}")

    # Create the Bronze schema if it doesn't exist.
    spark.sql(
        "CREATE SCHEMA IF NOT EXISTS workspace.retail_bronze"
    )

    # Execute ingestion.
    bronze_df = ingest_sales(
        spark=spark,
        source_path=args.source,
        target_table=args.target,
    )

    print("Bronze ingestion completed.")
    print(f"Records processed: {bronze_df.count()}")


if __name__ == "__main__":
    main()