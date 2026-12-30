import argparse

from pyspark.sql import SparkSession
from silver import process_silver


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)

    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    spark.sql(
        "CREATE SCHEMA IF NOT EXISTS workspace.retail_silver"
    )

    df = process_silver(
        spark,
        args.source,
        args.target
    )

    print("Silver transformation completed")
    print(f"Records processed: {df.count()}")


if __name__ == "__main__":
    main()