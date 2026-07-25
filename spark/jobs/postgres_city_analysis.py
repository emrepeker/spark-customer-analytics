import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_date,
    current_timestamp,
    round as spark_round,
    sum as spark_sum,
    when,
)


spark = (
    SparkSession.builder
    .appName("postgres-city-customer-analysis")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


postgres_host = os.environ["POSTGRES_HOST"]
postgres_port = os.environ["POSTGRES_PORT"]
postgres_database = os.environ["POSTGRES_DB"]
postgres_user = os.environ["POSTGRES_USER"]
postgres_password = os.environ["POSTGRES_PASSWORD"]


jdbc_url = (
    f"jdbc:postgresql://"
    f"{postgres_host}:"
    f"{postgres_port}/"
    f"{postgres_database}"
)


# PostgreSQL tablosunu 4 JDBC partition halinde paralel oku.
customers_df = (
    spark.read
    .format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "source.customers")
    .option("user", postgres_user)
    .option("password", postgres_password)
    .option("driver", "org.postgresql.Driver")
    .option("partitionColumn", "customer_id")
    .option("lowerBound", "1")
    .option("upperBound", "100001")
    .option("numPartitions", "4")
    .option("fetchsize", "10000")
    .load()
)


print(
    "JDBC partition count:",
    customers_df.rdd.getNumPartitions(),
)

customers_df.printSchema()


# Action 1: PostgreSQL verisi okunur.
source_customer_count = customers_df.count()

print(
    "Source customer count:",
    source_customer_count,
)


# groupBy işlemi city kolonuna göre Shuffle oluşturur.
city_summary_df = (
    customers_df
    .groupBy("city")
    .agg(
        count("*")
        .alias("total_customer_count"),

        spark_sum(
            when(
                col("customer_status") == "ACTIVE",
                1,
            ).otherwise(0)
        )
        .alias("active_customer_count"),

        spark_round(
            (
                spark_sum(
                    when(
                        col("customer_status") == "ACTIVE",
                        1,
                    ).otherwise(0)
                )
                / count("*")
            ) * 100,
            2,
        )
        .alias("active_customer_rate_percent"),

        spark_round(
            avg("age"),
            2,
        )
        .alias("average_age"),

        spark_round(
            avg("monthly_income"),
            2,
        )
        .alias("average_monthly_income"),
    )
    .withColumn(
        "analysis_date",
        current_date(),
    )
    .withColumn(
        "loaded_at",
        current_timestamp(),
    )
)


print("City analysis execution plan:")

city_summary_df.explain(
    mode="formatted",
)


# Beş satırlık sonucu tek JDBC bağlantısıyla yazmak yeterli.
(
    city_summary_df
    .coalesce(1)
    .write
    .format("jdbc")
    .option("url", jdbc_url)
    .option(
        "dbtable",
        "analytics.city_customer_summary",
    )
    .option("user", postgres_user)
    .option("password", postgres_password)
    .option("driver", "org.postgresql.Driver")
    .option("batchsize", "1000")
    .mode("overwrite")
    .save()
)


print(
    "City analysis successfully written to "
    "analytics.city_customer_summary"
)

print(
    "Spark UI is available at http://localhost:4040"
)

time.sleep(1200)

spark.stop()