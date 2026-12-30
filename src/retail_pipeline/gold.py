def aggregate_sales(df):

    from pyspark.sql import functions as F

    gold_df = (
        df.groupBy("store_id")
        .agg(
            F.countDistinct("transaction_id")
                .alias("total_transactions"),

            F.sum("quantity")
                .alias("total_quantity"),

            F.sum("gross_amount")
                .alias("gross_revenue"),

            F.sum("discount")
                .alias("total_discount"),

            F.sum("net_amount")
                .alias("net_revenue"),

            F.round(F.avg("net_amount"), 2)
                .alias("avg_transaction_value")
        )
    )

    return gold_df


def process_gold(spark, source_table, target_table):

    silver_df = spark.table(source_table)

    gold_df = aggregate_sales(silver_df)

    (
        gold_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    return gold_df