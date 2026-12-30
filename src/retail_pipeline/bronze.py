import csv

REQUIRED_COLUMNS = {
    "transaction_id",
    "transaction_date",
    "store_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount",
}


def validate_source_columns(actual_columns):
    missing_columns = REQUIRED_COLUMNS - set(actual_columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )


def ingest_sales(spark, source_path, target_table):

    from pyspark.sql.functions import current_timestamp, lit
    from pyspark.sql.types import StringType, StructField, StructType

    with open(source_path, encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        columns = reader.fieldnames or []

        validate_source_columns(columns)

        records = list(reader)

    schema = StructType([
        StructField(column, StringType(), True)
        for column in columns
    ])

    df = spark.createDataFrame(records, schema=schema)

    bronze_df = (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", lit(source_path))
    )

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    return bronze_df