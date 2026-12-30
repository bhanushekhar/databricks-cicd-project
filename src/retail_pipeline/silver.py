def transform_sales(df):

    from pyspark.sql import functions as F

    silver_df = (
        df
        .withColumn(
            "transaction_date",
            F.expr("try_cast(transaction_date AS DATE)")
        )
        .withColumn(
            "quantity",
            F.expr("try_cast(quantity AS INT)")
        )
        .withColumn(
            "unit_price",
            F.expr("try_cast(unit_price AS DECIMAL(12,2))")
        )
        .withColumn(
            "discount",
            F.expr("try_cast(discount AS DECIMAL(12,2))")
        )
        .filter(
            F.col("transaction_id").isNotNull()
            & F.col("transaction_date").isNotNull()
            & F.col("store_id").isNotNull()
            & F.col("product_id").isNotNull()
            & (F.col("quantity") > 0)
            & (F.col("unit_price") > 0)
            & (F.col("discount") >= 0)
            & (
                F.col("discount")
                <= F.col("quantity") * F.col("unit_price")
            )
        )
        .dropDuplicates(["transaction_id"])
        .withColumn(
            "gross_amount",
            F.col("quantity") * F.col("unit_price")
        )
        .withColumn(
            "net_amount",
            F.col("gross_amount") - F.col("discount")
        )
        .withColumn(
            "processed_timestamp",
            F.current_timestamp()
        )
    )

    return silver_df


def process_silver(spark, source_table, target_table):

    bronze_df = spark.table(source_table)

    silver_df = transform_sales(bronze_df)

    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    return silver_df