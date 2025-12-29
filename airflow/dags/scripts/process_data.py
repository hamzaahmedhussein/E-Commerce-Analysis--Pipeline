import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, datediff, to_date, when, rank
from pyspark.sql.window import Window

def process_data():
    spark = (
        SparkSession.builder
        .appName("RetailAdvancedTransformation")
        .master("local[2]")  # Limit parallelism for Docker
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "10")  # Reduce shuffles
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .config("spark.hadoop.fs.s3a.committer.name", "magic")
        .config("spark.hadoop.fs.s3a.committer.magic.enabled", "true")
        .getOrCreate()
    )

    BUCKET = "retail-lakehouse-hamza-2025"

    orders_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"s3a://{BUCKET}/raw/orders/*.csv")
        .dropDuplicates(["order_id"])
    )

    items_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"s3a://{BUCKET}/raw/order_items/*.csv")
    )

    customers_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"s3a://{BUCKET}/raw/customers/*.csv")
        .dropDuplicates(["customer_id"])
    )
   
    valid_orders = orders_df.filter(col("order_status") == "delivered")

    items_typed = (
        items_df
        .withColumn("price", col("price").cast("double"))
        .withColumn("freight_value", col("freight_value").cast("double"))
    )

    bad_items = items_typed.filter(col("price").isNull() | (col("price") <= 0))
    good_items = items_typed.filter(col("price") > 0)

    if bad_items.count() > 0:
        bad_items.write.mode("overwrite").parquet(
            f"s3a://{BUCKET}/quarantine/bad_items"
        )

    orders_enriched = (
        valid_orders
        .withColumn("purchase_date", to_date(col("order_purchase_timestamp")))
        .withColumn("delivered_date", to_date(col("order_delivered_customer_date")))
        .withColumn("estimated_date", to_date(col("order_estimated_delivery_date")))
        .withColumn(
            "delivery_days",
            when(
                col("delivered_date").isNotNull(),
                datediff(col("delivered_date"), col("purchase_date")),
            ),
        )
        .withColumn(
            "late_flag",
            when(col("delivered_date") > col("estimated_date"), 1).otherwise(0),
        )
    )

    order_totals = (
        good_items
        .select("order_id", "price")
        .groupBy("order_id")
        .agg(_sum("price").alias("order_total"))
    )

    fact_orders = (
        orders_enriched
        .join(order_totals, "order_id", "inner")
        .select(
            "order_id",
            "customer_id",
            "purchase_date",
            "delivery_days",
            "late_flag",
            "order_total",
        )
    )

    fact_orders.cache()

    customer_spend = fact_orders.join(customers_df, "customer_id")

    customer_window = Window.partitionBy("customer_state").orderBy(
        col("order_total").desc()
    )

    dim_customers = (
        customer_spend
        .withColumn("state_rank", rank().over(customer_window))
        .select(
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
            "state_rank",
        )
        .dropDuplicates(["customer_id"])
    )

    fact_orders.write \
        .mode("overwrite") \
        .parquet(f"s3a://{BUCKET}/gold/fact_orders")

    dim_customers.write \
        .mode("overwrite") \
        .parquet(f"s3a://{BUCKET}/gold/dim_customers")

    spark.stop()

if __name__ == "__main__":
    process_data()