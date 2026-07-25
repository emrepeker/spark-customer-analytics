import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    round as spark_round,
    when,
)


spark = (
    SparkSession.builder
    .appName("first-cluster-job")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 1,000,000 satırlık sentetik müşteri DataFrame'i.
# Veri başlangıçta 8 partition'a ayrılıyor.
customers_df = (
    spark.range(
        start=1,
        end=1_000_001,
        step=1,
        numPartitions=8,
    )
    .withColumnRenamed("id", "customer_id")
    .withColumn(
        "city",
        when((col("customer_id") % 10) < 5, "Istanbul")
        .when((col("customer_id") % 10) < 7, "Ankara")
        .when((col("customer_id") % 10) < 8, "Izmir")
        .when((col("customer_id") % 10) < 9, "Bursa")
        .otherwise("Antalya"),
    )
    .withColumn(
        "monthly_income",
        (
            (col("customer_id") * 37) % 80_000
            + 20_000
        ).cast("double"),
    )
)


# Transformation: Şimdilik veri çalıştırılmaz.
active_customers_df = customers_df.filter(
    (col("customer_id") % 3) != 0
)

print(
    "Initial partition count:",
    active_customers_df.rdd.getNumPartitions(),
)


# Action 1: İlk Spark Job oluşur.
active_customer_count = active_customers_df.count()

print(
    "Active customer count:",
    active_customer_count,
)


# Transformation: groupBy nedeniyle Shuffle gerektiren plan hazırlanır.
city_summary_df = (
    active_customers_df
    .groupBy("city")
    .agg(
        count("*").alias("customer_count"),
        spark_round(
            avg("monthly_income"),
            2,
        ).alias("average_monthly_income"),
    )
)


# Execution plan'ı gösterir; Action değildir.
city_summary_df.explain(mode="formatted")


# Action 2: Yeni bir Spark Job oluşur.
city_summary_df.show(
    truncate=False,
)


print(
    "Spark UI is available at http://localhost:4040"
)

print(
    "The application will remain active for 120 seconds."
)

time.sleep(1200)

spark.stop()