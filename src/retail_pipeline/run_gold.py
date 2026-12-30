import argparse

from gold import process_gold
from pyspark.sql import SparkSession


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)

    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    spark.sql(
        "CREATE SCHEMA IF NOT EXISTS workspace.retail_gold"
    )

    df = process_gold(
        spark,
        args.source,
        args.target
    )

    print("Gold aggregation completed")
    print(f"Records processed: {df.count()}")


if __name__ == "__main__":
    main()